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

# Storage and recovery

## Responsibility and boundary

The storage subsystem owns Lavik's in-memory top-level key indexes and its
primary durable representation. It routes keys to worker-owned logical
partitions, appends immutable record versions, serves staged or disk-backed
reads, reconstructs indexes and physical accounting at startup, and reclaims
obsolete records and extents online.

`StorageEngine` is the public boundary. In addition to process lifecycle and
ordinary String operations, it exposes typed List, Hash, Set, Sorted Set, and
Stream operations, pre-locked transaction variants, logical-database epoch
changes, snapshot and full-sync support, replica partition resets, and
maintenance and durability statistics. The command layer owns Redis semantics
and request admission; the transaction subsystem owns key arbitration; and the
replication subsystem owns role and session lifecycle. Storage supplies the
durable records and epochs those modules act on.

The top-level key indexes are runtime authority. An optional clean-shutdown
checkpoint serializes them as a one-shot recovery accelerator, but committed
records remain the durable source of truth and recovery falls back to scanning
them whenever a checkpoint is absent or invalid. Collections have compact
complete-value encodings. String, Hash, Set, List, Sorted Set and Stream also have
independently addressable complete group snapshots, selected through a sparse
object side index when the top-level index marks a grouped representation.
Their serving, transaction, recovery and graph-lifecycle boundaries are described in
[Grouped collections](09-grouped-collections.md). Collection writes promote
automatically at the compact-size threshold, while streaming imports construct
grouped graphs directly. Hash/Set use prefix routing; List uses ordered pages.
Sorted Sets combine ordered pages with a member-to-score prefix
index under one atomic root.
[Streams](12-streams.md) use ordered logical records for messages, nodes,
consumer groups and PEL state, with an independent user-visible message count.
Explicit full-image callbacks retain aggregate
materialization limits; grouped key transfers and collection snapshot streams
instead consume admitted pages.

## Ownership and runtime state

The startup storage selection controls buffer allocation, I/O submission and
device eligibility together. It is fixed before preparation and cannot change
while buffers or workers exist. An executable with SPDK support can also use
io_uring storage; kernel paths require io_uring and `spdk://` paths require SPDK.
The selection does not alter the durable format.

Storage separates three ownership domains:

- A logical partition is one of the 16,384 Redis hash slots. Its current key
  owner is `partition_id % worker_count`; that worker owns the partition's
  enabled logical-database indexes, mutation sequence, replication epoch,
  counts, and snapshot state. Cluster client mode enables only DB0; Single
  enables all 16, independently of Meta management. Primary and grouped-object
  index arrays are allocated together on their owner at worker × database
  granularity, including DB0, when a write, recovery, or replica import needs
  them. Empty reads and enumeration do not allocate indexes. Lightweight
  counts, epochs and population generations exist independently, so empty-DB
  flushes still invalidate WATCH, snapshots and full-sync state. Durable epochs
  and checkpoint capacity tables retain all 16 database slots in both modes;
  recovery rejects current records in disabled databases.
  Each activation admits both complete arrays before publication, and rejected
  admission leaves activation retryable. Arrays share the worker's entry arena
  and keep their addresses through flush and replica reset until worker
  teardown; those operations detach entries and buckets, not index objects.
  Remote readers acquire a separately published array pointer and otherwise
  fall back to the owner. Publication waits for a local DB intent quiescence
  boundary, including intents registered before allocation. Until that boundary
  new intents also use owner fallback; afterwards the existing index stripes
  provide transaction reader admission. This avoids exposing a first write's
  intermediate transaction state without cross-worker locks.
- A physical block has one current runtime owner. When the worker topology
  matches the topology recorded in its header, recovery retains the original
  writer if that worker can access the device. Otherwise recovery hashes the
  block ID and allocation epoch across the eligible workers. All workers are
  eligible on io_uring; SPDK eligibility is restricted to workers holding a
  qpair for the block's physical controller.
- Each device has one allocator owner, which serializes that device's ready and
  cold-free pools, scan bitmap, fixed metadata page generations, epoch mirrors,
  and allocation-epoch counter. io_uring initially assigns this role as
  `device_index % worker_count`. SPDK selects it from the controller's home
  workers, all of which hold a qpair, so metadata and allocation I/O never
  route to a worker that cannot open the namespace.

Every worker has one ordinary and one transaction append stream. Physical
streams are per worker, not per logical partition, so active 8 MiB staging
buffers scale with workers rather than with 16,384 slots. A worker also owns the
`BlockState` objects assigned to it, including committed and live byte counts,
staging identity, flush state, and defrag state. Runtime owner and allocation
epoch form immutable identity after publication. A shared atomic pin word
protects physical lifetime and closes admission to connection-worker reads
while maintenance owns the block. The owner is published atomically after
epoch initialization. The owner also publishes the durable record boundary
atomically so readers on other workers can check disk eligibility without
accessing its staging slots. Accounting and maintenance run on the owner.

Append-stream creation and rollover are single-flight within each stream. A
writer may release owner-local store state while physical allocation waits,
but it revalidates the current stream before publication and returns any
unused reservation to the device allocator. This prevents duplicate stream
publication without serializing ordinary and transaction appends against each
other. Staging buffers remain tied to active streams, and shutdown waits for
outstanding allocation work before destroying its state.

Logical key locks come from the transaction subsystem. Storage's pre-locked
interfaces require the caller to run on the key owner with the correct shared
or exclusive lock. Background expiry, relocation, snapshot, and replica work
participates in that same arbitration boundary.

## Persistence backends and physical layout

Active storage paths are existing regular files, Linux raw block devices, or
Bycorf SPDK storage paths. `Prepare` probes and validates them; it does not
create, extend, truncate, or preallocate a missing regular file. On the POSIX
io_uring backend, every worker opens the complete configured path table for
direct I/O. Every worker owns one fixed read arena and separate write slots.
Read leases borrow aligned, variable-length ranges. Each buffer pool owns a
Bycorf TLSF allocator that splits and coalesces ranges within its read arena.
The pool preallocates the allocator's descriptors outside DMA memory.
The read arena is split into registered regions where kernel limits require it.
Buffer-pool capacity is independent of registration success.
If full io_uring registration fails, a finite memlock allowance permits a
best-effort subset registration: per-device metadata workspaces and the owner's
immutable zero header first, then an aligned prefix of the read arena, write
slots, and maintenance images. The process-wide export image remains unregistered.
A lease outside the registered prefix or crossing a registration-region boundary
uses the same aligned memory with plain asynchronous I/O. On SPDK, a
worker opens only namespaces whose physical controller assigned it a qpair.
Weighted home-device assignment controls write placement independently of
qpair access. Each controller reserves qpairs for its home workers, then
assigns its remaining capacity to other workers, up to one qpair per worker.
A controller with enough qpairs is therefore directly accessible from every
connection worker. Namespaces on that controller share each worker's qpair.
SPDK also requires DMA buffer registration and fails initialization when that
registration or controller-qpair coverage is insufficient.

### Device metadata layout

Page numbers below are zero-based from the start of each device. Each page is
4 KiB. Let `C` be the capacity in 8 MiB blocks persisted in the device label.
Each bitmap has one bit per physical block, so it needs `ceil(C / 8)` bytes.
A metadata page has a 40-byte header and up to 4056 payload bytes. Each
bitmap therefore occupies `P = ceil(ceil(C / 8) / 4056)` A/B page pairs,
ordered A0, B0, A1, B1. For example, a 192 MiB device has 24 blocks and
three bytes per bitmap, so `P = 1`.

| Contents | First 4 KiB page | Pages on a 192 MiB device |
| --- | --- | --- |
| Device label | 0 | 0 |
| Epochs (33 A/B pairs) | 1 | 1–66 |
| System-state root (one A/B pair) | 67 | 67–68 |
| Allocation scan bitmap | 69 | 69–70 |
| Checkpoint discovery or archive dirty bitmap | `69 + 2P` | 71–72 |
| Archive state (one A/B pair on the lowest-ID device) | `69 + 4P` | 73–74 |
| Alignment padding between the archive slots and label backup | `71 + 4P`, if space remains | 75–2046 |
| Temporary device-label backup for upgrade or expansion | One page before the data region | 2047 |
| Data region | `2048 × DataBlockBegin(C)` | 2048 onward |

`FixedMetadataBytes(C)` ends immediately after the checkpoint bitmap.
`DataBlockBegin(C)` rounds that byte offset up to an 8 MiB block boundary and
returns its block number. Since the fixed prefix uses `69 + 4P` pages and
each block has 2048 pages, at least three pages remain before the data
region. The two archive slots and the separate label backup fit at every
supported capacity. Their use preserves the data offsets on v0.3.2
devices. [Layout constants and offset functions](../../include/lavik/storage/format.h)

The 40-byte metadata page header contains magic (bytes 0–7), format version 1
(8–11), page kind (12–13), header size (14–15), page index (16–19), payload
size (20–23), A/B sequence (24–31), CRC32C (32–35) and a reserved word
(36–39). On a page of kind
`kArchiveState`, the 56-byte `ArchiveStamp` follows the header:

| Bytes from start of archive page (inclusive) | Field |
| --- | --- |
| 40–47 | Storage-set ID (uint64) |
| 48–55 | Device ID (uint64) |
| 56–59 | Archive phase (uint32) |
| 60–95 | Object generation UUID (36 text bytes) |

The archive reader ignores slots unless both the metadata magic and the
archive-state kind match. If neither slot matches, the device opens as
untracked even when its alignment padding contains nonzero bytes.
Native storage startup rejects
incomplete restores and marks bound disks detached before allowing writes
without an archive provider. [Archive state encoding](../../src/storage/engine/archive_state.h)

The checksummed device label contains the storage-set ID, immutable device ID,
persisted capacity, member count, format version, and block size. Block IDs
encode the device ID above a 27-bit device-local block number, limiting one
device to 2^27 8 MiB blocks, or 1 PiB. Startup requires the complete initialized
member set, rejects duplicate or foreign devices, preserves labeled capacity
when a regular file has grown, and rejects a backing object that has shrunk.

Epoch metadata contains 16 database epochs, 16,384 partition replication
epochs, and the published and consumed checkpoint generations plus the
expected checkpoint block and entry counts. For epochs and both bitmaps,
the page-pair reader selects the valid slot with the highest sequence,
treats an all-zero pair as logical zero, and reports corruption when a
nonzero pair has no valid slot.

The system-state root is a separate, process-global A/B pointer at a fixed,
capacity-independent offset before the bitmap ranges and mirrored on every
configured device. It names one copy-on-write manifest extent containing
the complete Function-catalog extent list, local catalog generation and CRC64,
full-sync readiness and population state, and the latest promotion base.
Worker zero is the only manifest writer. A generation is recoverable only when
the same valid root exists on every device; recovery chooses the highest such
generation, so a torn multi-device update falls back to the previous common
state rather than combining fields from different commits.

### Data block layout

Each 8 MiB block starts with two 4 KiB header slots. Slot A starts at
block byte 0, slot B at 4096, and the payload at 8192. The following offsets
are relative to the start of **one slot**. Each row gives an inclusive byte
range in the current v2 encoding. [BlockHeader definition](../../include/lavik/storage/format.h)

| Slot bytes | Field | Meaning |
| --- | --- | --- |
| 0–7 | `magic_` | Block signature (`LVBLK001`) |
| 8–15 | `allocation_epoch_` | Identifies the current allocation of this physical slot |
| 16–19 | `version_` | Block header format version (2 for new writes) |
| 20–23 | `header_bytes_` | Size of the two header slots together (8192) |
| 24–27 | `block_bytes_` | Physical block size (8 MiB) |
| 28–31 | `writer_id_` | Writer ID within the recorded worker layout |
| 32–35 | `committed_bytes_` | Exclusive end of committed data measured from block byte 0 |
| 36–39 | `record_count_` | Number of records or entries, frame count for export backlog, zero for a payload extent |
| 40–47 | `max_lsn_` | Maximum physical log sequence number recorded for the block |
| 48–51 | `header_sequence_` | Orders header updates within the same allocation |
| 52–55 | `checksum_` | CRC32C over the entire 4096-byte slot, computed with this field zeroed |
| 56–59 | `layout_worker_count_` | Worker count when the block was written |
| 60 | `kind_` | 1 records, 2 payload extent, 3 indirect keys, 4 transaction, 5 checkpoint index, 6 Redis export backlog |
| 61 | `extent_no_crc_` | 1 disables the payload CRC for a payload extent |
| 62–63 | `reserved_` | Two reserved zero bytes |
| 64–67 | `extent_index_` | Extent ordinal, or the writer shard ID for a checkpoint chunk |
| 68–71 | `extent_payload_bytes_` | Logical payload length of an extent or checkpoint chunk |
| 72–75 | `extent_payload_checksum_` | CRC32C of that payload, zero for an extent with CRC disabled |
| 76–79 | Alignment padding | Aligns the next field to 8 bytes |
| 80–103 | `reserved_runtime_` | Three reserved zero words (64 bits each) |
| 104–111 | `checkpoint_generation_` | Checkpoint generation for index chunks, zero for other kinds |
| 112–4095 | Unused slot tail | Zero-filled by the encoder and covered by the slot CRC |

Record flushes write odd header sequences to A and even sequences to B.
Recovery validates both slots and chooses the highest allocation epoch, then
the highest sequence within that epoch. A single valid slot suffices. If the
other slot is not zero and fails its checks, the valid one can be the older one.
The scan then reads the page behind its committed end and logs a warning if a
record of the same allocation starts there. If no slot is valid but one is not
zero, the scan logs that it ignores the block. Extents
and checkpoint chunks carry their payload length and checksum in the header.
Redis export backlog blocks hold frames for an active full-sync session;
startup reclaims them. [Block header codec](../../src/storage/format.cpp)

Device label versions 2 and 3 admit both block header formats. Startup
upgrades version 1 labels before new writes. Enabling archiving selects
version 3 so older binaries cannot erase pending archive work by clearing
the checkpoint bitmap. The two roles share offsets and A/B sequences and
use distinct page kinds. A detached device retains its version 3 label.
Version and member-count updates first sync a tagged copy of the old label
to the last 4 KiB page of the metadata padding. Startup uses this copy if the
primary tears, then clears it after the replacement primary is durable.
Legacy blocks need no rewrite. Each slot carries its own format version.
Recovery derives the physical block ID from the device and slot address for
both versions. The historical ID field in v1 participates only in the CRC.
Both layouts place the version at byte 16. A byte-for-byte copy at another
physical address also passes the slot CRC.

Records are 8-byte aligned and carry their database and value type, key
representation, logical and physical sizes, transaction ID, database and
replication epochs, logical mutation sequence, absolute expiration time,
physical LSN, allocation epoch, and a per-record CRC policy with payload and
header checksum fields. A key digest
is deliberately absent from authoritative ordinary records: cold recovery
reconstructs it from the complete key under a fresh random seed. An optional
shutdown checkpoint can persist both its snapshot digests and their seed as
non-authoritative acceleration state. Record kinds are value, tombstone, and
keyless transaction commit decision. Both the storage write boundary and
recovery decoder enforce the durable 512 MiB maximum key length; a wider
internal or replication protocol argument limit cannot create a record that a
restart would reject.

The version-1 record wire layout has a 72-byte base header at explicit byte
offsets. A nonzero transaction ID and expiration timestamp each add one aligned
8-byte extension, so ordinary fixed metadata is 72, 80, or 88 bytes. The base packs
record kind, database, value type, external-payload state, indirect-key state,
grouped-root and auxiliary-group markers, CRC policy, and extension presence into one
16-bit word. An auxiliary group carries an additional 32-byte checked
identity containing its object incarnation, routing identity, retirement bit
and optional nested-command transaction decision.
Its identity is available without reading an external value; group payloads
retain complete snapshots, not read-time mutation logs. The group payload
envelope leaves framing space within the 1 GiB record-payload limit while
preserving the independent 512 MiB limit for each field and value. Hash and Set
use persisted-seed hash prefixes; List uses stable ordered page identities.
Sorted Sets use both disjoint identity spaces under their collection type.
The version-1 ordered-root payload has a checked presence flag for its appended
member Hash root, required for Sorted Sets and absent for other kinds. Roots preserve an independent
group revision, distinct from the source command sequence shared by mutations
in a replay envelope.
Header length is derived from
those flags and key length; total record length is derived from header and
payload length. Neither derived length is stored. The decoded `RecordHeader`
is a runtime view rather than a persisted C++ object representation.

Data record and value/key extent CRC generation is disabled by default and
selected at startup through `record-crc`. Each record persists a `no_crc` bit;
zero retains the checksummed interpretation of earlier records in this layout.
No-CRC records keep both checksum fields zero. Readers, recovery and defrag
honor each stored object's policy independently of the current startup option,
so records from alternating settings coexist. Structural, identity and bounds
validation always applies. Rewritten records use the current write policy;
reused extents retain their own persisted policy, protected by their block
header CRC. Device labels, block headers, fixed metadata, shutdown checkpoints,
system-state/catalog extents and replication frames always retain their CRCs.
Readers predating these flags cannot consume no-CRC objects.

Compact Hash and Set values and nonempty hash-routed leaf bodies use
`LHVALUE2`. The 16-byte little-endian header contains the eight-byte magic,
a 32-bit entry count and a 32-bit total byte length including the header.
The length's high bit marks an additional 16-byte routing seed carried by
demoted compact values. Leaves use their root's seed. Readers also accept
`LHVALUE1` with a fixed 32-byte header and no seed. Re-encoding a value or
leaf writes the current format. Untouched leaves can retain the older format
in the same collection. Older binaries cannot read the new payloads.

The compact Stream payload uses the current `LXS1` layout, including persisted
macro-node entry counts that preserve approximate-trim boundaries across
restart and RDB export/import. It does not reconstruct those boundaries from
current settings or accept earlier development layouts without node counts.
Grouped Streams project their ordered records into the same logical format;
the grouped root and page identities remain local durable metadata.

Record, root and type-specific payload versions are independent. Storage
readers and native replication peers must support the payload encodings they
consume; matching outer record versions alone do not establish compatibility.
See [grouped collections](09-grouped-collections.md) for List and Sorted Set
payload formats and compatibility. Redis RDB versioning follows the external
Redis format independently.

The current version-1 format also includes checkpoint metadata and the
system-state root and manifest. During pre-deployment development this layout
directly replaces earlier layouts that also used version 1; there is no
compatibility decoder. Older media, including the earlier 104-byte record
layout, must be reset before this build starts.

Keys of at most 2 KiB stay complete in the index and record header. Longer
keys use a stable 16-byte UUID in every root, auxiliary and tombstone header;
the indirect-key flag identifies this representation. A
worker-owned UUID registry resolves the immutable original bytes. It uses
`ScanHashMap` and shares the worker's index entry arena and memory admission;
registry insertion is admitted before writing a new KeyRecord. Periodic
maintenance advances incremental rehash and shrinking even without long-key
traffic. Runtime lookup still hashes the original key and verifies complete
bytes on a digest collision. Small-key requests never consult this registry.

Dedicated `kIndirectKeys` blocks pack UUID-to-original-key records through a
separate, lazily opened append stream. KeyRecords use whole-value storage;
keys exceeding a block's available payload (8 MiB less headers) use ordinary
payload extents. KeyRecords are never grouped. The UUID includes its logical
slot and remains stable when its physical record moves or worker count changes.
A KeyRecord is durable before a referencing user record can enter staging.

Indivisible values and oversized KeyRecords use a record containing an extent
manifest. Each reference identifies a dedicated extent block by block ID,
allocation epoch, byte count, and payload checksum. The extent header repeats
its index, length, and checksum, plus an independent no-CRC flag. User value manifests contain only value bytes;
they never repeat the original long key.

Every allocated user-record block retains its UUID references, including
obsolete versions, expired values and aborted transaction prepares. Its recovery
dependencies survive until the allocation bit is durably cleared. On each
worker, physical records and in-flight operations referencing the same UUID
share one strong reference to its registry object. Local pins survive
suspension and remain on their originating worker until any remote read
completes. Once only the registry holds the object, its KeyRecord becomes dead.
The UUID registry tracks all remaining physical KeyRecord copies; shared key
extents are reclaimed only after the last such copy's block is retired.

Dedicated KeyRecord blocks keep this reclamation dependency one-way. A user
block can qualify for defrag while its obsolete records still pin UUIDs for
recovery. In a mixed block, one such pin could keep a large KeyRecord live
and the block above the defrag threshold. The pin would then survive because
the block that owns it never retires. Two mixed blocks could likewise keep
each other's KeyRecords live.

KeyRecord cleaning has a separate relocation routine and shares device permits,
allocation reserves and durability fences with other storage maintenance. It
updates one UUID-to-location entry after the new copy is durable. Ordinary
record defrag never interprets KeyRecords as user entries.

Recovery hashes each original key while rebuilding the UUID registry. The
registry keeps its digest, length and storage location. After the KeyRecord
scan, each owner advances any remaining registry expansion before attaching
checkpoint references or scanning roots. If memory admission blocks migration,
both tables remain readable and periodic maintenance retries online.

Once all physical owners are known, recovery verifies that copies of a UUID
have identical bytes. For distinct UUIDs with matching digests and lengths,
it compares originals one pair at a time. Only byte-equal keys share a
recovery identity.
Only digests with multiple distinct originals need a UUID per index winner.
The root and child scans use this same classification while each physical
record pins its own UUID. Each nonempty KeyRecord block holds a recovery
pin until all workers finish live-byte accounting. This prevents read
completions from triggering premature defrag. The subsequent block sweep
checks eligibility once the allocators are ready.

User String writes of at least 8 KiB use fixed 8 KiB group records, regardless
of key length. Existing larger compact Strings remain readable and can promote
on subsequent writes; representation thresholds do not constrain decoding.
Dedicated KeyRecords retain their whole-value representation independently of
this user-value rule.
Grouped String roots carry byte length and graph identity. The grouped lifecycle,
including direct segment indexing and root-only TTL updates, is described in
[Grouped collections](09-grouped-collections.md).

## Startup and recovery

### Preparation

`Prepare` runs before Bycorf workers start. It validates the worker count,
flush alignment, per-device defrag concurrency, configured
paths, capacities, and membership. A fresh regular file must be an 8 MiB
multiple. A raw device uses its complete 8 MiB blocks and ignores a shorter
tail. With the current fixed metadata and a per-device reserve of at least eight blocks,
each device needs at least 80 MiB. A fresh set with no system-state root denotes
the canonical empty Function catalog and consumes no foreground block merely
to record that absence. Catalog bodies and manifests use the ordinary
foreground allocator; insufficient capacity rejects the state-changing
operation without replacing the current durable or runtime catalog.

One process owns a storage set at a time. `Prepare` locks every file and block
device before it reads their contents. The kernel can complete a write after the
process that issued it was killed, reaped, and has lost its locks. So `Prepare`
also waits for these writes, and a successor never reads metadata that a
predecessor can still change. A request in flight keeps a regular file open for
writing, and the kernel grants a read lease only without a writer. A block device
has to report no write in flight after it has been claimed. Startup waits up to
10 seconds in total and then fails without touching the files. Offline restore
does the same. Files that belong to another user or are on a filesystem without
leases have the lock only, and so do block devices whose I/O accounting
(`queue/iostats`) is off or cannot be read; startup logs a warning for them. A
filesystem without lock support logs a warning and leaves exclusive use to the
operator. SPDK controllers are bound to one process instead.

Startup then reads the label and the fixed metadata pages with ordinary file
reads and drops each range from the page cache first. A direct write to a block
device leaves a page alone that another program, such as udev, read while that
write was in flight.

Before labeling an uninitialized device, startup clears and persists its
fixed metadata prefix. During expansion it also installs the epochs
and common system-state root inherited from existing members before labeling
the added device. On first initialization, device 0 records a one-member set
until every device has a durable label. Restart with the complete set can
therefore finish an interrupted bootstrap using the ordinary expansion path.
Expansion advances existing members' counts after all new labels are durable.

An explicit reset validates every target before writing and zeroes the fixed
metadata prefix through the first data-block boundary. This is a logical reset,
not a secure erase of the data region. Subsequent allocation invalidates both
block-header slots before making an activation bit durable; it does not erase
the old payload bytes.

After labels are resolved, preparation loads the newest valid epoch and bitmap
page on every device. Epochs only increase, so the runtime vector is the
component-wise maximum of all device copies; a later mirrored update also
repairs stale fields on a lagging member. It separately selects the highest
system-state root common to all members, reads and validates its manifest and
Function dump, and records whether an interrupted full sync requires startup
to remain fenced.

If fixed metadata names an unconsumed checkpoint, worker 0 first advances its
consumed generation on every device. All recovery workers then walk disjoint
topology-aware stripes of the checkpoint bitmap. A small prefix read first
classifies matching chunks without reading every 8 MiB body. The exact
per-partition, per-database capacities are then validated against the root and
used to allocate each owner-local index's final power-of-two bucket table.
Only after every owner has finished that allocation do scanners double-buffer
the checkpoint bodies. The prefix directory redistributes those
blocks to their durable shard first, so the index owner performs both body I/O
and installation without a cross-worker decoded batch. After validating the
body checksum, each individually validated inline-key entry is installed
directly from its pinned I/O buffer. The entry carries its validated logical partition and
runtime digest, so key bytes have no intermediate owning copy and recovery
does not recalculate Redis slots or key digests. io_uring owners can open
every configured path. Under SPDK a shard can delegate reads to a worker
with a qpair for the block's controller.
This removes incremental index rehashing, cross-worker installation, decoded
entry batches, and per-key routing hashes from inline-key checkpoint recovery while
retaining worker-bounded temporary I/O memory. Grouped roots and indirect keys
use sequenced metadata fragments, with admitted scratch for one complete key
and directory. Recovery restores grouped views without reading collection
values. It validates UUID dependency chunks and retains their block identities
until the KeyRecord pass makes the UUID registry available.
Barriers reduce per-worker block, entry, capacity, and shard totals and
verify each loaded index against its declared size. Only blocks from the
selected generation count toward the expected totals. A missing block,
generation or topology mismatch, invalid bound, checksum failure, or
capacity mismatch during validation triggers a full record scan.
Validated inline keys merge with that scan. Recovery rebuilds indirect
winners, grouped views and UUID dependencies from durable records.

Startup clears the discovery bitmap even when no checkpoint is usable.
With a valid checkpoint, owners reread the UUID chunks directly into the
physical reference tables after the KeyRecord pass. A failure during this
replay stops startup. Scanners return checkpoint blocks to the cold-free pool
after all rereads finish and before the ordinary record header scan.

### Per-worker initialization and teardown

`InitializeWorker` creates the worker's aligned buffer pool, registers the
fixed-file table, and opens the paths accessible on that backend. Before worker
startup, io_uring assigns weighted home devices for foreground allocation.
SPDK groups namespaces by physical controller, assigns weighted home devices,
and expands qpair access with the remaining controller capacity; startup fails
unless every controller and every worker can be covered. Worker barriers then
coordinate one parallel recovery rather than independent
worker-local boots. Request readiness follows successful completion of the
complete recovery and allocator-cleanup sequence; the exact moment a listening
socket exists is not the readiness boundary.

Startup metadata I/O borrows the prepared maintenance read and device write
workspaces; temporary SPDK metadata qpairs close before worker queues open.
Recovery then borrows the maintenance images, including for delegated reads,
and drains outstanding I/O before reuse or maintenance startup. Checkpoint
prefetch and fallback follow the [checkpoint lifecycle](06-shutdown-index-checkpoints.md).

After worker recovery, the Function catalog decodes the selected dump and
stages it independently on every worker before Redis readiness. A missing root
on a fresh set is the canonical empty catalog and needs no durable allocation.
An existing root with a bad manifest, extent identity, checksum, dump, or
inconsistent compile result fails startup; recovery never substitutes an empty
catalog for corrupt durable state.

Recovery proceeds as follows:

1. Workers divide physical scan work across the configured devices. io_uring
   stripes every device across all workers. SPDK scans each namespace only on
   that controller's qpair owners and strides the namespace across those
   owners. A clear allocation bit is authoritative and skips block I/O. A set
   bit leads to a header read.
2. An all-zero or wholly invalid header on an allocated block is a permitted
   activation false positive and becomes reusable. A valid temporary Redis export
   block is also reclaimed immediately; a new process has no matching PSYNC
   session or continuation cursor.
3. A valid extent header contributes extent identity. With a validated
   checkpoint, an ordinary record block contributes only its header because
   the checkpoint already supplies its winning index entries. Without one,
   ordinary record blocks are read through their committed boundary.
   A validated checkpoint proves that transaction winners were promoted and
   their source blocks retired; any remaining transaction headers are stale
   activation remnants and are reclaimed without merging their records.
   Without a checkpoint, transaction blocks are read through their committed
   boundary. Zero page padding is skipped, while record bounds, allocation
   epochs, topology, keys, and checksums are validated. Recovery computes
   runtime digests from inline keys or reuses the digest computed during
   the KeyRecord pass.
   Scanners route records to key owners in batches. They divide a 64 MiB
   process-wide target across workers and reduce each batch to leave room
   in the scanner's remaining memory share for index construction. The
   target accounts for allocated capacity and temporary overlap during
   growth. A record that exceeds the target forms its own batch.
4. Records from obsolete database or partition replication epochs are ignored.
   Commit decisions are collected independently of those keyed-record filters.
   The prerequisite scan reads transaction blocks to collect commit decisions
   alongside indirect keys and extent block ownership. After all scanners finish,
   worker 0 combines their decisions into an immutable index shared by the
   root and child scans. Only explicit commit records establish membership.
   The ordinary scan merges committed records, marks blocks with grouped
   roots or children, and counts grouped records by key digest. Workers
   use the combined counts to select the same digest ranges. Each range
   merges its grouped roots with already installed ordinary winners before
   admitting children. Each physical UUID dependency is registered once,
   in the pass that consumes its record.
5. Each key owner chooses the highest mutation sequence. For grouped roots
   with the same sequence, the higher local revision wins. To break a tie
   between physical copies, the scanner reads the current winner's LSN
   into a fixed maintenance buffer on demand. The key owner repeats the
   lookup because another batch may have replaced the winner during I/O.
   Recovery also rebuilds whether the winner shields an older, potentially
   live value. Within each range, scanners revisit only marked blocks.
   Key owners keep one eligible version per group identity across batches
   and publish complete directories before moving to the next range. All
   ranges share the decision index, UUID aliases and expiration cut. During
   [graph reconstruction](09-grouped-collections.md#recovery-reclamation-and-snapshots),
   workers apply the expired-root exception. Only after a complete graph is
   validated and published do workers route its reachable children and their
   extents to physical owners in bounded batches. Each child's transaction
   and command-batch IDs accompany its live bytes.
6. A cross-worker accounting pass walks each in-memory winner index once and
   charges every surviving root and referenced extent exactly once to its
   physical block owner. After installing the winners, each worker limits
   its share of the 64 MiB routing target to a tenth of its remaining memory
   budget. A stable cursor pauses to apply the per-owner batches and resumes
   at the next entry. For transaction-tagged roots only, the key owner groups
   each batch by physical block and rereads the winning headers into a fixed
   maintenance buffer. The physical owner uses the recovered transaction IDs
   to protect commit decisions during cleaning. One external value's manifest
   remains an indivisible unit. Each sender verifies the live references
   against durable extent headers in its fixed buffer before charging the
   owner. Reclamation waits until all senders finish.
7. Recovery reconstructs ready and cold-free allocator state, reclaims orphan
   extents before it needs new space, and repairs expired winners using the
   same clock and expiration authority as graph reconstruction. Roots discarded
   during reconstruction retain separate deletion requests with UUIDs pinned
   before relocation begins. Workers scan the remaining indexes in bounded
   batches, pinning long-key UUIDs under the key owner's lock and reading
   original keys individually. After all batches, each worker waits for
   outstanding writes in its records flush window. This makes all tombstones
   appended for indexed and detached winners durable before readiness.
   If resource exhaustion prevents an append, recovery may remove an
   unshielded indexed winner [without a tombstone](#expiry-and-tombstones).
   The flush cannot persist that removal. After a crash, the same value can
   reappear if its record survives and the clock rolls back before its expiry.
   An indexed winner that shields an older value or has groups stays in the
   index in this case, with the remaining ones, and active expiration retries
   after startup.
   Only confirmed disk exhaustion permits skipping a detached root's repair.
8. Recovered blocks remain sealed. Each worker's next physical LSN and the
   global transaction ID counter are seeded above all durable values before
   periodic flush, active expiration, transaction cleaning, and optional Tomb
   Raider work begin.

Changing the worker count does not rewrite data during startup. Old physical
blocks may temporarily be remote from their keys; foreground replacement and
background defrag gradually move live records to current key owners.

After the runtime has torn down a worker's I/O and coroutine frames, the server
calls `StorageEngine::FinalizeWorker` on that worker's native thread. It
destroys the complete `WorkerStore`, including worker-affine `ScanHashMap`
state, before engine-wide storage objects are released.

## Runtime read, write, and flush flows

The ordinary and transaction streams each support an optional
[block publisher](16-record-block-objects.md). After local header sync, the
writer retains the immutable staging prefix until publication completes.
Participant durability fences advance only after the transaction publisher
acknowledges the corresponding data.

### Append and index publication

Logical mutations funnel through `AppendLocked`. The partition's mutation
sequence advances, external payloads are prepared if required, and a record is
prepared for the current worker's ordinary or transaction staging
block. Client writes may carry a transport-neutral `MutationPrecondition`;
after every potentially suspending lock, read, snapshot, extent, and block-
allocation step, `WriteRecordLocked` validates it synchronously immediately
before WATCH invalidation and staging/index publication. Background work,
replica replay, and rollback do not depend on client authority. Once admitted,
the record is appended and the in-memory index is updated immediately; it may
point at staged bytes that have not crossed a crash-durability boundary. Staged
reads use that buffer directly.

Opted-in single-key writes to existing small inline Hash, Set, List and Sorted
Set records retain exclusive key intent but release worker store state while
reading and preparing the replacement. Publication reacquires store state and
validates the source's logical version and population; same-version GC relocation
is allowed, and append resolves the current physical predecessor for retirement.
The command's database admission remains held through publication. This applies to HSET/HMSET,
SADD/SREM, ordinary single-key List writes, and ZADD/ZINCRBY/ZREM. Successful
no-ops and transitions to empty or grouped values also validate before returning
or publishing. Multi-key operations, transactions, Stream writes,
native candidate/loading paths and compact external values and indirect keys retain
their separate locking contracts. Ordinary online replay can use the same
guarded single-key paths. Ordinary String GET does not acquire the store-state
mutex; String SET still acquires it for append-state mutation.

Ordinary single-key Hash/Set insertion, List push and opted-in Sorted Set
add/increment also prepare new collections outside worker store state. The
command retains exclusive key intent even for an absent key, together with
database admission. Preparation owns admitted private data, including initial
group pages and both Sorted Set indexes when the new value is large. Publication
revalidates population, writer/authority state and logical absence at the
original command time; expired or tombstone predecessors may have moved or
been reclaimed. Fresh graph incarnations are assigned together under store
state only after durable batch admission. Preparation allocation failure
publishes no key.
Creation within transactions, multi-key and native candidate/loading adapters
retains their separate preparation contracts.

Existing grouped Hash/Set point writes, String segment writes and typed
List/Sorted Set/Stream writes also prepare private pages without worker store
state, including under retained EXEC/Lua key intents. They carry immutable
predecessor metadata and admitted page ownership through preparation, then
reacquire state and validate population and logical identity before any
publication or successful no-op. Sorted Set preparation covers both the ordered
and member graphs. GC-only physical moves are refreshed, not treated as
conflicting logical writes. Random Set pops,
full-image callbacks, promotion and candidate ingestion retain their separate
preparation contracts; all paths share the same atomic grouped writer.

Runtime indexes retain key identity, logical version, record coordinates, and
the state needed to serve the current value. The physical block's owner and
allocation epoch live once in `BlockState` rather than being repeated for
every key. Before a location crosses an ownership boundary or a suspension,
the key owner reads that published immutable block identity and materializes a
self-contained `RecordLocation`. The physical owner validates the snapshot on
use, preserving block-reuse and ABA protection. These index representations
are runtime-only; durable block and record headers retain the fields needed for
restart validation.

At startup the primary index sizes block IDs for the device count and the
largest labeled block capacity. The shared arena preserves an opaque page tag
for the lifetime of its entries, including detached entries. Only the primary
index interprets the tag to restore the standard device and local block
coordinates. A flag beside the block ID indicates whether the entry
retains the high mutation sequence word in its tail. Both representations
preserve the sequence value for 64-bit comparisons.

The primary index stores the aligned record length in the prefix, with a
tail extension for large records. For ordinary inline Strings it reconstructs
the logical size from the record length, the disk header size and the
alignment padding. Header size depends on the original key length or indirect
key ID, transaction tag and expiry. Grouped and external values and records
using the length extension retain an explicit logical size.
Auxiliary arrays own fixed-width values independent of the arena.

A primary index page has one immutable key representation, published with its
address in the arena directory. Complete keys can be stored verbatim or packed
as decimal digits or seven-bit bytes. A mixed key keeps its prefix (verbatim
or seven-bit packed) and its packed decimal suffix in the same entry. Lengths,
hashes and equality refer to the original bytes. Scans and checkpoint writers
keep caller-owned decode buffers alive while borrowing unpacked views. Neither
records nor checkpoints depend on the in-memory encoding.

An update keeps its entry identity while the existing representation has
room. Changes to the size encoding, growth beyond a retained width and
expiry subtype changes can require replacement. The append path admits
replacement memory and handle capacity before publishing the write.
Pointer-keyed side state follows the replacement. A primary entry can also
reserve a slot at the end of its value tail for a resident String. It holds
inline bytes or a reference to a separate allocation. Its presence bit is
private to the index. Checkpoint fallback uses the inactive Tomb Raider
round mark to break ties and clears it before serving.

Runtime key digests use one operating-system-seeded SipHash key shared by all
workers and do not affect Redis-slot routing. A cold recovery chooses a fresh
seed; a successful shutdown-checkpoint recovery restores the checkpoint seed
before hashing any key so its serialized top-level digests remain valid.
External keys and decoded Hash or Set fields retain or reconstruct a digest
only as a lookup aid, and collisions are verified against complete keys.
Only the one-use checkpoint restores top-level digests and their seed.
Persisted collection routing seeds remain local to the collection and never
determine top-level lookup after recovery.

All partition and logical-database indexes on a worker allocate entries from a
shared arena, so sparse indexes share capacity instead of stranding it at
partition boundaries. Startup allocates its complete page directory, charging
16 MiB of descriptor storage to each worker before recovery; entry pages remain
demand-allocated. The directory stays at one address and publishes page layout
atomically. Handle-to-address resolution can run concurrently with owner-side
allocation when the caller protects the resolved entry and arena lifetimes;
it does not pin entries or make the hash tables safe for concurrent access.
Allocator mutation remains owner-local. Private auxiliary arenas retain
incremental directory allocation and owner-only access.
The primary-index object arrays are allocated once for the worker's partitions
and enabled logical databases and charged to that worker, including while
empty. Each primary key index reserves 32 cache-line-isolated atomic
read-admission states within those objects. Its bucket arrays remain demand-allocated,
start at 32 buckets, and never shrink below 32 while nonempty; checkpoint
recovery applies the same floor. Reader admission is explicitly enabled only
for a published map with a fixed arena directory and an externally protected
map lifetime. A remote reader registers atomically in the low-hash stripe,
performs only const lookup, and releases its guard before suspending. Writers
close the affected stripe and suspend their owner coroutine until existing
readers drain, then resolve entry identities again before mutation. The last
reader of a closed stripe notifies the owner; transaction arbitration and
structural writers recheck readiness there.
Shared overflow-directory growth and population replacement close all stripes.
Resizing closes admission before changing table layout, defers behind existing
readers, and stays closed through the final table switch and old-table release.
Owner lookups and periodic maintenance retry deferred resizing; nesting keeps
resize completion from reopening another writer's scope. Recovery and detached
populations remain private, and grouped-object and auxiliary maps retain their
owner-only layout and bucket sizing. Transaction intents retain stripe closure
through queued and executing work, so a remote index snapshot cannot observe
an intermediate multi-key mutation.
A population detached by `FLUSHDB`, a replica reset, or a replica abort retains
ownership of that arena until reclamation finishes. Replica promotion and
abort reuse the same worker-local detached-index drain as synchronous database
flushes, so a completed lifecycle
cannot leave old index arenas or record-block live-byte accounting queued for a
later rebuild. The drain covers the worker FIFO; it is not partitioned by
replication attempt.

Ordinary online growth remains incremental. During cold recovery, the owner
advances primary index expansion after each new insertion until it finishes or
memory admission blocks progress. This spends extra time in the merge to avoid
retaining old tables across partitions that the scan may never revisit.
Shutdown-checkpoint recovery knows each final population exactly and allocates
its settled bucket table before installing entries, avoiding intermediate
rehash tables without changing the steady-state load factor or representation.
Optional per-key state such as expiration may change an entry's concrete
representation. The owner serializes replacements. Suspended readers revalidate
saved identities, and transaction undo handles follow the replacement entry.

Index growth is failure-atomic. Before appending a record whose publication
needs a new or replacement entry, storage admits the required entry and table
capacity from the current worker's memory share. Incremental expansion likewise
prepares its destination capacity before removing source entries. Admission or
index-capacity failure returns `ResourceExhausted` without publishing a record
that cannot enter the index; an admission rejection during expansion leaves
both tables searchable and the maintenance step retryable. Lavik does not
turn a physical allocator failure into a command or recovery status: an actual
`std::bad_alloc` remains unhandled and terminates the process. This keeps
recoverable capacity policy separate from a process that can no longer uphold
its in-memory invariants.

`--max-memory` is divided into fixed worker shares. A worker cannot borrow
another worker's unused balance. Online admission limits retained growth to
90 percent of each share. Startup recovery can use the full share, including
candidate deques, winner maps, and grouped reconstruction vectors. Scan/apply
batches check the accumulated footprint, and retained index growth continues
to use admission. Temporary-container growth is checked at batch boundaries rather
than throwing quota exceptions inside partially modified hash tables. Bounded
I/O scratch, decoded payloads, and allocator overhead still require RSS
headroom.

After all recovery coroutines return and workers collect their heaps, retained
bytes plus pending admissions and full-sync reservations must fit both the full
process budget and each worker's full share. Exceeding either stops startup.
Usage above the online limit alone triggers a warning. The 90-percent policy
resumes before startup import and serving. An over-budget worker rejects new
retained growth while reads and reclamation that need no such growth can
proceed. Admission resumes as soon as the requested allocation fits. A deletion
needs some memory before it can release any: for the list of the records that it
retires, and sometimes for an index entry of another size. It may reserve up to
95 percent of the share for this, so it also works when the online share is
used up.

Retained memory includes fixed read/write pools and maintenance, device-metadata,
zero-header, and export workspaces. These are allocated at startup and retained
until their owners tear down after I/O drains; allocation failure prevents startup.
Registration and reuse across startup, recovery, and serving do not allocate
or charge a second copy. Each device allocator owns an 8 KiB metadata write
workspace, serialized by its coroutine mutex. Each worker owning a device
allocator also owns one immutable 8 KiB zero header shared by concurrent block
clears across its devices; allocation publication still uses the device mutex.
[Redis export](05-replication.md#redis-psync-export) owns a separate process-wide
workspace.

The read arena's preallocated descriptors and allocator control state are also
charged. Borrowing or returning arena ranges does not change retained capacity.
Ordinary-heap assembly outputs remain charged until their owner processes the
return. Acquiring read ranges and assembly outputs has no additional
retained-admission gate, allowing reads and reclamation to progress at the
waterline; live output charges constrain later retained growth.
Accounting covers owned capacity, excluding allocator overhead and SPDK's full
hugepage reservation. See the [memory metrics](../operations/metrics.md#memory-metrics)
for the reported counters.

Accounting ownership remains bound to the allocation's origin,
so destruction credits the same worker even when it occurs elsewhere. INFO and
metrics aggregate those worker-owned counters without changing foreground
ownership.

Ordinary client request buffers use a separate quota, five percent by default,
which `maxmemory-clients` can express as a percentage or absolute size or
disable. Bounded request-time scratch is not admitted allocation by allocation;
protocol and object-size limits bound untrusted inputs, and safe failure paths
report `ResourceExhausted`. Consequently `--max-memory` bounds accumulating
retained state rather than acting as a strict RSS ceiling, while the remaining
headroom absorbs allocator, request, and I/O peaks.

Full-sync coverage scales with the key set and lifetime of a session, so it
pre-reserves reusable credit within the retained-memory boundary. Redis-
compatible RDB snapshots similarly reserve capacity before retaining dirty-key
identities. If snapshot capture cannot be admitted, only that snapshot is
invalidated: the foreground mutation still completes, and materialization
reports `ResourceExhausted` instead of publishing an incomplete cut. Once
explicit admission succeeds, unexpected physical allocation failure follows
the process fail-fast policy rather than becoming a second admission result.

Extent construction is synchronous with the foreground write. Each extent's
payload and unused header slot are written and synchronized before its header
commit slot is written and synchronized. Only after all children are durable
can the root manifest record be appended. Failed construction queues already
created extents for reclamation and fail-stops the writer on storage I/O
failure.

Extent allocation and buffer ownership are registered under worker store state.
The foreground coroutine retains a pin on its unpublished extent and exclusive
ownership of its bounded buffer while encoding and waiting for device writes
and synchronization without that mutex. Completion reacquires store state before
releasing the pin/buffer, observing writer failure or reclaiming an orphan.
The manifest remains unpublished until all child extents are durable; shutdown
drains the owning operation before destroying its storage state.

Standalone replacements do not immediately retire the old durable record.
The old version remains live in physical accounting until the replacement's
flush completes, ensuring recovery always has at least one durable copy.
After retirement settlement, the worker may retain one empty batch buffer for reuse.
Idle capacity is admitted against the worker's retained-memory budget and released
by periodic flush maintenance after expiry.

Multi-key durable writes use transaction blocks. Each participant's
tagged records become durable first. `CommitTxWrites` waits for all participant
durability fences, then appends a keyless `kTxCommit` and requests its flush.
Recovery keeps tagged records only when that decision exists. Superseded
versions remain charged until the commit record itself is durable. Until then,
an ordinary write that replaces a tagged record is itself tagged with the same
transaction, and a transaction that replaces one orders its commit record after
the pending one. See
[Durable commit handoff](03-transaction-coordination.md#durable-commit-handoff).

Successful common multi-key, keyed write-capable Lua, and EXEC paths hand their
receipts to a worker-local commit coordinator instead of spawning one coroutine
per transaction. One runner per worker drains at most 256 receipts at a time.
With a backlog it merges fences for the same block incarnation up to the
greatest required committed boundary and requests those unique frontiers in
parallel. Each transaction awaits its own data fences before appending its
commit decision. A multi-transaction batch appends its decisions before
requesting their shared flush, then waits for durability before publishing
grouped decisions. A singleton batch retains the direct path. The queue
high watermark is 4096 receipts: crossing it makes the command wait for queue
capacity before replying, but not for commit durability. Direct callers such
as SORT STORE and list-move operations still wait through tagged-record fences
and commit-record append. Even an awaited `CommitTxWrites` only requests the
commit-record flush; it is not a synchronous crash-durability fence.

The ordinary, transaction, and indirect-key append streams borrow from the
same fixed write pool as extent writes. Under buffer pressure,
the worker counts buffers already draining from sealed or yielded blocks toward
FIFO demand. For an uncovered borrower it pauses one active stream and flushes
its tail. If a completed flush must wait for a reader pin, the worker checks
for another donor. Paused streams remain active and protected
from reclamation. Block identity, append position, cumulative record counts,
and header sequence survive independently of buffer ownership. A stream can
borrow any returned buffer and resume beyond its durable prefix; old pages
stay on disk and are neither copied nor rewritten. Reads use staging only for
the tail present in the currently attached buffer.

An RDB snapshot retains the physical allocation independently of readers
using the current write buffer. While a block has a staging slot, the owner
tracks these references on the slot. A temporary buffer return preserves
the slot and its references. Before detaching a sealed slot the owner adds
those references to the block pin count without suspending. This lets a
writer obtain a flushed buffer even if a scanner needs a key lock that the
writer holds. Readers using the buffer itself must still drain first.

Foreground and relocation writers release worker store state and join the same
owner-local FIFO; a returned slot transfers directly to its oldest waiter.
Writers recheck outstanding buffer demand on exit. Capacity does
not depend on completing transactions that themselves need a buffer to commit.
Rollover, lifecycle freezes, and maintenance sealing end the physical stream;
buffer pressure alone does not. A failed storage writer fails pending slot
acquisitions without recycling its still-referenced staging memory.

Relocation bypasses the foreground physical-allocation gate and retains access
to the defrag disk reserve: a foreground allocator may itself be waiting for
reclamation. After write-slot waiting, relocation revalidates its source before
publication. Each worker owns three independent 8 MiB read buffers, one each
for defrag, transaction cleaning, and Tomb Raider. At most one scanner of each
kind runs per worker, so it can retain its image across I/O and relocation waits
without borrowing write slots or allocating fallback scan buffers.

### Reads and pins

Explicit String residency is local to a running instance. The key owner
loads and verifies the full logical value and revalidates its population and
version before publishing it in the index. Small ungrouped Strings can reside
entirely in the entry arena. Other Strings use one contiguous allocation
charged to the worker's normal memory budget until the last reference is
released. Undo copies inline bytes or retains the previous allocation.
String replacement and TTL changes preserve residency, while unpinning,
deletion, expiry cleanup and type changes release it. Physical relocation
preserves the attached bytes.
Neither replication nor persistence carries the residency choice.

Ordinary disk reads use only the startup read arena on both backends. A full
record or extent uses an exact aligned range when one is immediately available;
otherwise it streams through smaller chunks. Chunk acquisition reduces its
preferred size under pressure and waits FIFO when even its minimum range cannot
fit. A request larger than the arena fails immediately rather than waiting for
impossible capacity. Reservations are made before scheduling waiters, so new
requests cannot steal a handed-off range. Cross-worker lease returns are routed
to the arena owner before reuse or coalescing. No read expands DMA capacity.

Block pins survive waiting and all chunks, and the same identity, population,
checksum, and relocation checks apply before exposing data. Assembly outputs use
ordinary heap memory, including on SPDK. Compact mutation sources detach their
checked values into ordinary memory before retaining views across lock or append
waits, so a queued writer cannot hold the arena needed by an earlier writer.

Standalone single-key reads explicitly admitted by the command table can
read directly on their connection worker after ordinary request, database and
serving-generation admission. GET and read-only Hash, Set, List, Sorted Set/GEO
and Stream commands share this path. Transaction-owned reads, multi-key reads
and blocking operations retain their owner-side coordination. Repeated random
replies retain their existing bounded snapshot streamer.
Standalone `HGET`, `HGETALL`, `HKEYS`, `HVALS`, `SCARD`, `SISMEMBER`,
`SMISMEMBER` and `SMEMBERS` also attempt this path when the connection worker
owns the key. They use the same published-index admission and pin the block
for payload reads. Closed mutation intents and unsupported representations
retain the ordinary locked owner path.

A short index reader guard on the key owner protects a complete-key snapshot.
Under this guard the connection worker copies inline String bytes into the
reply or retains the resident allocation. Grouped roots require a successful
decision. Pending or failed decisions go to the owner. Both reply forms
survive index replacement and socket backpressure without using read arena
capacity.

For disk reads the worker pins the block and validates its allocation
identity before dropping the index guard. Only durable, non-grouped,
non-external records of the expected type whose block owner is also their key
owner qualify, and the connection worker must have device I/O access. Length
commands can answer from the same protected index metadata without a block pin
or payload buffer. Closed admission, unsupported representations, expired
entries, concurrent admission contention, and an unavailable full-record range
in the connection worker's read arena return to the normal owner route. The
connection worker probes the arena without waiting; the owner reader can
stream smaller arena chunks and wait for capacity. Stream and Sorted Set
whole-value callbacks exceeding the bounded inline workspace also retain the
owner's scratch-admission path. Index misses use the same transaction and
population admission checks.

Eligible single-chunk reads explicitly admitted for coalescing join a bounded
in-flight registry on the actual submitting worker. Remote compact reads use
their connection worker; ordinary GET, MGET waves, read-only compact owner
calls and group/page loads use the physical block owner, including after
relocation retry. Staging, chunked assembly and ordinary compact
mutation/maintenance readers bypass the Flight registry. This admission choice
is preserved across buffer waits, owner routing and relocation retry; stored
physical versions are immutable regardless of admission. Group/page snapshot
loads may also serve mutation preparation; those consumers edit owned decoded
or re-encoded outputs, never shared bytes. Exact physical record identity and
population fences determine sharing; workers never share a registry. Remote
compact reads do not add a key-owner hop. The producer owns its pin, DMA
buffer and stable completion object independently of request frames.
Cancellation detaches a waiter without cancelling that producer. Completion
removes the entry before waking consumers, so the registry never caches
completed results. Every consumer validates its own record and population
context before exposing bytes. Reads that cannot join or start a flight
proceed independently, including when the worker denies the registry's
metadata reservation. Once admitted, registry allocation failure is fatal
to the process.

A result with one remaining consumer retains an exclusive lease and GET adds
bulk framing in that buffer. Multiple consumers receive immutable handles over
the same physical bytes, with separate GET headers and tails. Shared retained
bytes have a worker-local limit that lasts through the final consumer's return,
including socket backpressure. Only the buffer owner changes reference state;
foreign consumers send generation-fenced return tickets to that owner.
An in-transit return retains its consumer reference until the owner handles it.
Slots are reused after their final return, with wrapping 48-bit generations
matched by equality; stale tickets are assumed not to survive a complete
generation cycle of the same slot.
Collection handlers share compact evaluation and reply semantics with owner
reads. The connection worker can encode compact `HGET` values, Set membership
results and bounded full Hash/Set projections directly from the held read
lease. Other collection paths retain owned results through reply streaming.
Command parsing precedes consumption of any captured read error. No borrowed
index entry survives suspension.

The index snapshot orders the read before a subsequently admitted writer. The
block pin survives I/O and cancellation cleanup, so writes can append and retire
old live-byte accounting while the read finishes. Defrag closes remote pin
admission before inspecting the count; the last pin on a pending block asks its
owner to reconsider reclamation. Flush uses the same close-before-count order
when retiring a sealed staging buffer: either it releases the buffer immediately
or the last pin notifies the owner to finish the release. A backup or full sync
pins the blocks of its index snapshot and reads them later. The owner therefore
admits new local pins on a record block whose release has begun for as long as
another pin holds it, and refuses them once none is left. Database/replication epoch and population-generation
changes invalidate an in-flight payload read. Worker shutdown drains I/O and
destroys suspended frames on all workers before destroying any remotely
referenced index, arena or block state. After that all-worker barrier, storage
reclaims any producer or shared result whose completion or return notification
was suppressed by shutdown, without waking waiters or posting maintenance work.

An owner-local ordinary single-key GET may resolve its complete inline-key index entry
without registering a shared transaction lock when that logical database's
lock table is empty. The empty-table observation and index lookup do not
suspend, so the lookup is the read's linearization point. A multi-shard writer
registers intents on every participant before any shard executes; an existing
writer therefore makes the table nonempty, while a writer registered after the
lookup overlaps the GET and can be ordered after it. Optimistic GETs do not
populate the table, so a read-only workload keeps this fast path available.
Any existing lock, an external index key that needs asynchronous verification,
or a physical-location race falls back to the original shared-lock path and
rereads. Transaction-owned reads always use that locked path directly.

Tombstones and expired values are invisible; an expired observation can enqueue
a bounded active-expiration candidate. A record is eligible for disk I/O when
its entire byte range lies within the durable prefix of the same block
allocation. The physical owner can serve any record still present in its
write buffer, including flushed pages. It rechecks the buffered range and
the durable boundary after waiting for a read buffer.
`LoadValue` and its single-location `LoadValueLocal` share an
awaitable embedded in the caller's task. Local inline reads, including staged
copies, use that task directly. Buffer contention retains the pool's FIFO
handoff and schedules an owner-local continuation under the caller's task class;
it does not require a waiter coroutine. An exclusive awaitable retains its pin
and buffer through completion; an admitted immutable read transfers them to
the independent producer. Each awaitable validates record identity, checksums,
and population before returning its result. Grouped reads enter their graph reader directly;
cross-owner, external, and relocation flows use lazy helper tasks. A stale
logical read resolves the current same-mutation location before resuming its
caller, while a single-location read returns the stale status to its enclosing
representation-specific retry loop.

Worker-local MGET uses `BatchGetLocked` after the command has acquired its key
locks. It classifies index entries in one coroutine and issues ordinary-size
local inline records in waves paced by nonblocking arena acquisition. When a
range cannot fit, an existing wave drains first; a record that cannot fit an
empty wave falls back to the complete reader and its chunked path. Eligible
entries join the submitting worker's immutable read registry, including reads
started by GET. Each wave has an explicit entry bound because shared followers
do not consume arena ranges. One completion barrier covers all producers and
followers, including synchronous submission errors. Every entry independently
checks its logical identity and population after completion, and all leases
are returned before a chunked fallback, relocation retry, or the next wave can
suspend. Staged, remote, external, indirect-key, and stale-validation
cases fall back to the complete `GetLocked` state machine, preserving the ordinary
identity and relocation checks without one coroutine per key.

Before returning disk bytes, storage validates block and record allocation
epochs, record identity, database and replication epochs, mutation sequence,
type, key, and checksums. A pin prevents the block from being physically
released while I/O is active. Defrag can change the physical location without
taking the reader's key lock; a stale physical read aborts and follows the
current same-sequence relocation, while a true logical mutation becomes a
normal miss.

External values read and validate every extent on its current owner and
assemble the logical value in manifest order. Whole-extent and slice reads
share a physical-read awaitable that retains its pin across buffer waiting,
I/O, and validation. Slices validate the entire extent before copying any
requested bytes. Local extent routing and physical reads need no child task;
cross-owner dispatch retains the runtime's task bridge. The output buffer
outlives every extent read, including on error. A move-only
`ReadBufferLease` may cross to the connection worker; destruction returns an
arena range or frees a heap output on its storage owner.

### Flush and durability

A configured dirty-byte threshold or periodic interval, a full block, an
extent-dependent overwrite, a transaction fence or commit, defrag, and shutdown
can all request a flush. The threshold starts work without requiring a full
submission-sized batch; explicit durability requests also flush smaller tails.
The flush snapshots the staged prefix, zero-pads its tail to a direct-I/O page,
and advances the append cursor to the following page so an already durable data
page is never modified again. Appends can accumulate beyond that immutable
snapshot while its I/O is in flight. A separate startup limit bounds each
data write for both staged snapshots and payload extents. It respects the
storage set's direct-I/O alignment and leaves commit headers indivisible.

Each worker appends ordinary records to one block at a time. Its flush window
tracks allocations in append order. At depth P, up to P ordinary blocks may
flush concurrently while a successor accepts appends. Before block i can flush
or roll over again, block i−P must be sealed and fully durable, including any
tail appended during an earlier snapshot. Snapshots of one allocation publish
in order. Transaction and indirect-key snapshots each use one position in the
worker's flush queue. Each stream publishes its own blocks in order while
independent streams may flush concurrently.

The durable order is:

```text
write new data pages and, on the first flush, the zeroed unused header slot
fdatasync
write the selected block-header slot as the commit marker
fdatasync
publish the snapshot as disk-backed and settle retired versions
```

Flush completion advances one block boundary to the end of the synchronized
snapshot. Records appended during I/O remain staged. Flushes retain only
the retirements belonging to each snapshot and need no index entry addresses
or per-key updates. Recovery initializes the boundary from the validated
block header. Reusing a physical block clears it before publishing the new
allocation.

System-state commits reuse the extent child-before-root rule. A replacement
catalog body and the complete manifest are written and synchronized first.
The writer then publishes the inactive A/B root and synchronizes it on each
configured device. Catalog and promotion updates always copy forward the
other fields from the last committed manifest, preventing independent writers
from losing each other's state. An ambiguous per-device root result fail-stops
the system-state writer and globally fences request serving. Restart resolves
the result through the highest common generation before service becomes
available again.

The manifest also retains an opaque Replication-owned population identity and
an optional Clean Shutdown Proof. The proof is committed with the final catalog
and population tokens after all workers cross a shutdown durability barrier.
Startup consumes it through the same common-root commit before permitting
mutations. A destructive FULL clears both identity and proof before any reset;
readable records or a PromotionBase alone cannot restore automatic candidacy.
The bounded shutdown metadata allocator can publish this certificate after
foreground allocation closes, without starting refill work or waiting for
reclamation. Optional index checkpoint construction follows this logical
shutdown boundary and does not substitute for the certificate.

The first flush durably clears the header slot not selected for the new
allocation before committing the selected slot. Later header writes alternate
slots. A dirty tail appended while a snapshot is in flight is requeued when it
reaches the trigger threshold, without waiting for the periodic timer. A sealed
or yielding stream's remaining tail is requeued at the front regardless of size
so an older allocation can release its position in the window.

An ordinary successful command is therefore not necessarily crash-durable at
reply time. `StorageDurabilityStats` reports dirty staging bytes, pending
flushes, pending transaction decisions and a latched terminal failure flag.
Successful quiescent completion requires both no pending work and no failure;
a concurrent diagnostic snapshot is not a per-command durability fence.
Other records leave the last 512 KiB of a transaction block to commit records,
so that the commits of acknowledged transactions find space on a full device.
Records and prepared group batches that are too large for that may use a whole
empty block.
Foreground capacity exhaustion before a queued commit append retains its
receipts for retry; later commits on that worker wait behind it. Other queued
commit failures and storage I/O failures fail-stop storage. Direct, awaited
commits retain their command-specific error and rollback behavior.
Graceful shutdown stops these retries
when it closes request admission and all
replication target/source transports first; source flow teardown releases
retained backlog cursors that could otherwise keep an accepted publisher
suspended. It drains accepted requests, joins the Meta control client when
configured, joins target apply work, aborts partial replacement roots,
and drains source handshakes, exports, and history. No accepted directive,
replication apply, or source-log transition can therefore mutate storage behind
the checkpoint boundary. Before the final flush, storage waits for queue-owned
transaction commits as long as they keep finishing or block flushes make
progress, however long a full queue or the write buffers ahead of it take. It
gives up when neither happens for five seconds. Failed commits are
discarded without further retry or an added drain period. Terminal failure or
timeout fails shutdown and prohibits a clean certificate, even when pending
work has already returned to zero.

For the optional index checkpoint, storage performs two freeze-and-drain rounds around transaction cleaning.
The first resets even header-only active streams and drains flushes, extent
reclaims, expiration, and retirement accounting. Worker 0 next forces
transaction cleaning to promote all committed tagged winners into durable
ordinary records. Because that cleaner may append or retire records itself,
every worker seals and drains once more and reaches a second barrier. Only
after a locked check proves that no mutator, queued flush, or runtime failure
remains may each worker serialize its frozen index shard; worker 0 publishes
their discovery bitmap and generation root through fixed metadata when
`shutdown-checkpoint yes` is configured. Transaction cleanup or checkpoint
failure leaves the previous generation consumed and shutdown continues with
authoritative ordinary and transaction records durable. An I/O failure
fail-stops further writes, rejects the clean checkpoint, and retains staging
buffers so already staged reads do not follow recycled memory.

## Allocation and maintenance lifecycles

### Allocation bitmap and cold reuse

The persistent allocation bitmap is the recovery authority, not merely an
allocation hint. Device allocators activate ready IDs in batches and keep a protected
reserve per device: eight blocks, or 1/128 of the data blocks if that is more.
On a small device with many workers it is two blocks for each worker of the
device, but at most a quarter of the data blocks: on a full device, each worker
may have to open one block for transactions and one for relocated records.
The reserve counts every free block of the device, also those that are not
activated yet, because it can be larger than one activation batch.
Defrag and a rollback, both its records and the extents of a large value, may use
all of the reserve; a failed rollback stops the server. Transaction commit
records leave one block for each relocation in progress and one more: they are
small, and the cleaner cannot free the blocks of a transaction before its commit
is durable. Deletions leave one additional block. This lets clients delete keys
after ordinary writes run out of space, until tombstones consume the deletion
reserve. Every other write is limited to blocks above the reserve. To append
to a block opened from the reserve, an ordinary writer must first restore the
reserve, replacing that block with a normal one if necessary. This protects
the reserve even when writes share append streams with relocation and
deletion. Active expiration of a key that shields no older value has its own
fallback for a [full device](#expiry-and-tombstones) and uses no reserve.

Emptying a block needs up to one new block before the old one becomes free. If
many workers did this at the same time with little space left, all of them could
stop half-way. A relocation pass therefore starts only if the device has a free
block for every pass in progress and one more, or if no other pass is running.
The transaction cleaner frees its sources only at the end of a round, so its
promotions leave one more block when they run at the same time as others.

A refused multi-key write restores its index entries and writes nothing: without
a commit record, recovery discards the records that it has already stored. A
rollback queues the blocks of the restored versions for defrag again, because a
pass may have skipped these versions while they were hidden.

Each worker first balances
foreground allocations across its weighted home devices. io_uring can then
fall back to every other configured device; SPDK allocates only from its home
devices, even when spare qpairs give it read access to other controllers.
Foreground allocation may wait while an active flush, extent reclaim, or
runnable defrag can still return space. Only defrag on an eligible device
counts, including candidates queued behind another device's work on the same
worker. If scheduling fails even after a retry, the worker's queue stops
counting until a later request succeeds. Repeated failures to find relocation
space stall only the source device. A successful relocation clears that stall
even when it writes to another device. Allocation reports exhaustion only after
a stable observation with no progress in flight. Paused defrag queues do not
count as runnable progress, so a full-device write can report exhaustion.
Resuming defrag allows later allocation to wait for and use
the reclaimed block. Before an allocation reports exhaustion it raises the live
share up to which blocks are defrag candidates, in steps from 50 to 87.5
percent, and queues the blocks that now qualify. It does this only when the
transaction cleaner, which costs less, did not free a block in time. The share
returns to 50 percent when the device has space again. Blocks with the records of
long keys always keep the limit of 50 percent. Each moved long key waits for its
own flush and so starts a new page, and a fuller block could need as much space
as it frees.

A foreground writer that has released worker store state also waits for an
already running transaction-cleaner round before treating exhaustion as final.
Returning a block wakes capacity waiters immediately; round completion wakes
them even if leases or pins prevented reclamation. Other writers can take every
block that a round returns, so an allocation also waits for the next round if
the last one retired a block. After one second, the next refusal is final. A
writer that needs space ends the pause between two rounds. If that is a long
pause and something changed since the last round, the writer waits for the round
too. A round without progress ends the wait, so the cleaner's persistent retry
loop cannot make a writer wait for its own live transaction. Relocation uses the
protected reserve and does not join this foreground wait.

One writer for each append stream allocates, and the others queue behind it. If
it is refused, the writers that are already in the queue try once more, but do
not wait for space. Otherwise each of them would wait for the full time after
the one before. Deletions do wait, because they are what frees space.

Current reclaimed-block lifecycle is:

```text
source has no live references and no pins
clear allocation bit and fdatasync metadata
place block ID in device-owner cold_free
before reuse, zero the stale 8 KiB header and fdatasync
set allocation bit and fdatasync metadata
publish block ID to the ready pool
assign a fresh allocation epoch
```

Every activation invalidates both header slots before its allocation bit becomes
durable, including offsets beyond the reconstructed allocation cursor. That
cursor is derived from currently set bitmap bits, not a durable historical
high-water mark; a retired tail can retain old records after restart. Unused
ready-pool entries therefore have no recoverable header from an earlier life.

A block with a failed device read is not placed in either free pool again while
the process lives, because values written to it could be accepted and then be
unreadable. A reader sets the mark before it releases its pin, so the owner sees
it before it can free the block. The same holds for a checkpoint block that
could not be read at startup before the fallback to the record scan. The mark is
runtime state: the allocation bit is clear, so recovery neither reads nor
remembers the block. At most 1% of the blocks of a device, and at least one, are
held back; beyond that, blocks are reused and the limit is logged.

A destructive replica reset makes the prior records logically obsolete by
epoch; it does not make their blocks immediately allocatable. Partial-attempt
blocks and retired-but-unreclaimed blocks remain excluded from reported
available capacity until they complete this lifecycle. Full rebuild therefore
uses ordinary allocator and retained-memory admission instead of reserving a
second full dataset up front, and it may report resource exhaustion when the
in-place transition has insufficient reclaimable capacity.

A crash before the bit is cleared still scans the old allocation. A crash
afterward skips the stale body. A crash during reactivation sees either a clear
bit or a durably zero header, never a recoverable record from the cold block's
previous allocation. An ambiguous bitmap write freezes that device allocator
until restart selects the newest valid metadata page.

### Defrag and extent reclamation

Extent blocks are reclaimed as whole units; they are never defrag candidates.
An extent owner waits for pins, removes runtime state, and returns the ID through
the cold-free bitmap lifecycle.

An ordinary records block becomes a defrag candidate only when it is durable,
inactive, unpinned, and at most 50 percent live, or more while
[space is short](#allocation-bitmap-and-cold-reuse). Its owner scans the committed
image and asks each current key owner to relocate only an index-current record,
preserving mutation sequence, epochs, expiry, and logical type. Concurrent
mutation, epoch change, or prior relocation makes the candidate stale rather
than overwriting newer state.

Every relocation produces a destination durability fence. The source bitmap
bit is not cleared until all fences from the current and any earlier partial
pass have crossed durable destination headers, the source has no live bytes,
and its pins drain. UUID dependencies are released only after source
retirement is durable. Per-device permits and the protected reserve
bound maintenance concurrency and prevent one device from consuming another's
recovery capacity.

### Expiry and tombstones

Read paths treat an expired value as absent immediately. Each worker starts a
bounded expiration/index-maintenance coroutine after recovery, including when
no keys have TTLs. Only expiration-authority nodes scan for expired values and
process deletion candidates; maps without expiring keys are skipped. Before
acting, the worker rechecks mutation sequence and deadline under the key's
exclusive lock.

The coroutine's interval and per-cycle scan, deletion, and index-maintenance
budgets are process-wide runtime settings exposed through `CONFIG SET/GET`.
Workers sample budgets after waking and retain them for that cycle; changing
the interval affects the next sleep without interrupting an existing one. While
expired keys wait, a worker may use a bounded multiple of the scan and deletion
budgets. As the backlog clears, the budgets gradually return to their configured
values.
These settings neither grant expiration authority nor bypass pause/drain
boundaries. Defaults, ranges, and commands are documented in
[Active expiration tuning](../operations/active-expiration.md).

Standalone authority uses a permanent in-memory expiration capability.
Meta-managed owners instead receive a revocable capability whose absolute
deadline uses Linux `CLOCK_BOOTTIME` and cannot outlive the matching finite
serving lease. Each queued expiration candidate carries the exact capability
through the final storage mutation precondition. Expiry, replacement, or
revocation therefore cancels delayed work without turning that cancellation
into a storage failure. Initial installation binds the same atomic lease
deadline used by request and native-source admission. Ordinary same-epoch
renewal updates this shared deadline and preserves queued capabilities;
renewal after expiry or revocation installs a distinct epoch after cleanup.
Workers cache ownership of the shared capability through independent reference
counts; queued candidates retain their captured capability across cache refresh.
Validity is never cached: admission and final mutation checks still observe the
capability's revocation state and shared lease deadline.
Disabling expiration on local owner loss revokes the shared epoch immediately,
so an outstanding Meta Ack cannot renew stale owner authority.

`QuiesceExpiration` is a nestable drain independent of authority revocation.
Controlled failover holds it after request mutation drain while the old owner
captures a stable replication frontier, and a replacement of that same pause
transfers the hold without reopening expiration between desired states. The
hold is released only when the source-pause intent disappears. Tomb Raider is
not governed by the finite capability or this pause: its authority is the
completeness and availability of the local physical population, independently
of request-serving authority.

Deletion normally publishes a durable tombstone before retiring the value,
remaining safe across wall-clock rollback. If foreground space is exhausted,
runtime expiration and startup cleanup may instead remove an unshielded expired
value from the indexes and live-byte accounting to restore write capacity.
Startup cleanup leaves grouped values to runtime expiration.
Shielding values require a tombstone because an older durable value could
otherwise reappear. A value of a pending transaction stays in the index until
its commit record is durable, because a later write to the key has to find it to
[become part of that transaction](03-transaction-coordination.md#durable-commit-handoff).
For grouped values, the root and side view leave the
indexes together and the auxiliary graph is retired; UUIDs remain dependencies
of their source record blocks. A surviving root can therefore name reclaimed
children; [grouped recovery](09-grouped-collections.md#recovery-reclamation-and-snapshots)
defines when that incomplete graph may be discarded. This full-device exception
relies on the on-disk deadline: clock rollback before durable deletion can make
the graph unrecoverable, but never authorizes returning an older live version.

Storage owns one permanent Tomb Raider scheduler on worker zero. The scheduler
checks the configured schedule and local population gate before admitting a
round. Complete, usable populations are eligible on standalone and Meta-managed
nodes, including replicas disconnected from their source. Owner leases,
physical roles, and transport connectivity do not grant or revoke this local
maintenance capability. Tomb Raider marks tombstones and shielding values as
initially unclaimed, sweeps all ordinary and transaction record blocks, claims
candidates for which an older value survives in the current database epoch,
and only then clears stale shielding or erases unclaimed tombstones. The
sweep ignores TTLs for both explicit deletion and natural expiration. A
clock correction can make an expired record visible during recovery, so
its physical retirement must be durable before that record can be ignored.
Each worker captures its blocks' durable and append boundaries, scans their
unflushed staging tails, and then reads the corresponding disk prefixes. A
staging scan pins one buffer across key lookups and claim batches, releasing it
before disk-prefix scanning or retirement waits. A disk-prefix read pins its
block only while the read runs. A captured tail whose buffer was already
returned is durable and is scanned from disk instead. The sweep
neither forces a flush nor seals streams; its two ranges cover older values
that could otherwise survive premature tombstone removal. Runtime block removal
can precede durable allocation-bitmap retirement, so an absent runtime block
alone never proves that its old values are unrecoverable. Before capturing its
local block set, a sweep waits for pending record-block retirements to become
durable. If a captured block is being retired, the sweep waits for that
retirement, then skips the obsolete allocation and continues the same round.
Claims already made from that block remain conservative: they can retain a
tombstone for another round, but cannot permit premature deletion. A
transaction block that cannot be read ends the round without removing anything,
because its values are unknown; tombstones stay until a later round reads or no
longer needs that block. The same applies when the separately stored long key of
a value in a transaction block cannot be read, and when any block contains a
damaged record. The round state is process-local.
A crash or shutdown can forfeit a round because recovery reconstructs the
conservative tombstone and shielding state and the next round repeats the proof.

Index capacity follows removal from the in-memory index: replacing a value with a
tombstone retains its slot, while erasing the entry enables incremental bucket
shrinking. When a worker is close to its memory limit and tombstones hold a
relevant part of its share, the scheduler therefore starts a round ahead of the
configured time and limits such rounds to a fraction of the elapsed time.

Random deletions of small values can exhaust the deletion reserve before any
block qualifies for ordinary defrag. A refused allocation wakes a background
capacity check on the devices each worker can use. Once all workers have room
for ordinary allocations, the scheduler stops checking until another refusal.

If tombstones occupy enough of the reserve, the scheduler runs an early sweep.
If it reaps too few and space is still tight, a follow-up round lets defrag
relocate progressively denser record blocks before marking. It shares defrag's
buffer, device permits and pacing. The worker admits one block at a time and
rechecks free space before admitting another. Recovery stops new pressure
relocations. The round still sweeps every surviving block on every worker
before reaping, including sources that could not be retired. Shutdown and
population changes can cancel relocation between records.

A device read error during a client-triggered sweep ends the round without
latching a runtime failure. The tombstones stay, and the scheduler applies
the same backoff as for a round that reclaimed too little space.

Worker-local maintenance completes pending rehashes even without
foreground requests or expiring keys, including on replicas. It shares the
expiration pause/drain boundary used by stable scans and shutdown checkpoints.
Shrinking preserves entry addresses and the cursor guarantee that continuously
present entries are visited at least once; a cursor can revisit merged buckets.
Memory admission can defer shrinking without preventing entry removal.

The population gate stays closed through startup recovery and import. Storage
uses its private population generation to close the gate, request an active
round to forfeit at a safe checkpoint, and drain it before a destructive FULL
reset or source-less population initialization. Replication reports population
begin, final completion, and joined abort; it does not manage Tomb Raider or
carry maintenance tokens. Only successful completion of the current population
change can reopen the gate; an interrupted rebuild and stale completion
callbacks cannot expose partial data to cleanup. Native FULL
completion includes root promotion and installation of every flow's final cut;
Redis Cluster import includes every source in the session. Shutdown closes and
drains the gate before storage freezes, and a fatal storage fault keeps it
closed. These internal boundaries preserve the configured schedule. The
user-facing `TOMBRAIDER OFF` only prevents future rounds and lets a running
round finish.

### Database and transaction cleanup

`FLUSHDB` and `FLUSHALL` advance monotonic database epochs. Storage persists the
new epoch values to every device before publishing them in memory and detaching
the affected per-partition indexes. Recovery therefore rejects the old
population even if the process stops before online reclamation finishes. The
database is observably empty after detach; SYNC waits for detached-index
retirement, while ASYNC ensures the same background reclaimer runs without
waiting for it. Reclamation is started on every worker before SYNC awaits any
worker, and runs after command gates, publication order and Group drain are
released. A wait or retirement error propagates without repeating the committed
flush or completed retirement. Neither SYNC nor ASYNC promises that every
obsolete disk extent is immediately reusable.

Tomb Raider can overlap FLUSH without a whole-round drain. A round binds its
mark/sweep/reap proof to database epochs and worker-local index generations;
the latter distinguish local detach from the earlier global epoch publication.
Changing either invalidates the whole proof and the next round starts again.
After asynchronous work, cleanup revalidates that context before modifying the
index. Final erasure retains the local key and store-state locks shared with
index replacement, and already-erased records complete retirement accounting
before cancellation. Owned handles and physical allocation-epoch checks protect
record lifetime separately from logical generation checks. Detached-index
reclamation remains the owner of the old FLUSH population.

Managed command callers pass a mutation precondition down to device epoch
persistence. After the device owner acquires its allocator lock and IO buffer,
the first write validates that precondition before changing pending metadata.
The serial device loop shares one commit-start flag: later devices and detach
cannot cancel an already started commit on authority revocation. Standalone,
trusted replay and internal recovery omit the precondition. Short writes and
write/synchronization failures propagate and latch the existing storage fault;
FLUSH adds no retry or online repair. Recovery takes the maximum valid epoch
across devices, including a partial device-set commit, so an IO error does not
prove that the old keyspace survives. The A/B page format is unchanged.

Native FULL rebuild uses the analogous partition-epoch boundary for all 16,384
physical partitions, even when the desired cluster manifest is sparse. Each
reset batch persists a fresh target-local candidate epoch before it detaches
the prior index, and returns that epoch to replication so the logical manifest
epoch can be bound to the exact local incarnation at handoff. Snapshot and tail
records populate the new in-place indexes while the server is LOADING; there is
no parallel staging root or retained active root. Promotion verifies every
partition reached handoff, drains replica writes and the worker-local
detached-index queue, then persists database epochs and clears the sync state.
Abort performs the same write drain, detaches the partial attempt, and drains
that queue before it allows a later attempt to reuse runtime index capacity.
Detached-index completion covers index destruction and record-block live-byte
settlement. Value extents continue through the existing asynchronous retirement
path, and UUIDs remain a `retired-unreclaimed` dependency until
the parent record block's allocation bit is durably clear; allocator capacity
excludes both forms of debt until they actually reach the cold-free state.

Epoch invalidation is durable, but cluster readiness is not a storage property.
After restart, storage may recover records from the latest local epochs while
the replication layer constructs a new boot-scoped `NOT_READY` group and keeps
serving closed until a fresh directive proves a complete population.
The target-local epoch persisted here is distinct from both a manifest entry's
logical partition epoch and Meta's committed group-level partition replication
epoch. The latter two fence control-plane population identity; neither can
substitute for the storage epoch used by recovery.

Transaction cleaning seals a Tx block when its append stream rolls over, has
received no append for one minute, or has a nearly full tail with no active
writer at a cleaner round. A deletion that finds no space also seals the
emptiest open Tx block of all workers, if that is almost empty and has no active
writer. Once the block is durable and every transaction
represented in it has settled, the cleaner can relocate its
current committed winners into ordinary untagged blocks and discard aborted
or obsolete versions. It awaits each relevant commit decision's durability
before promotion. A block carrying a commit decision remains allocated until
every Tx block naming that transaction or grouped batch has no live tagged
winner, dependency pin, or unpaid relocation fence. Durable ordinary copies
can survive a crash without the old decision even while their Tx source blocks
remain allocated. If the device is short of space and a round could free
nothing, the cleaner copies the commit decisions that other blocks still need
out of the empty ones, waits until the copies are durable, and frees the empty
blocks. Recovery accepts a commit record from the Tx block of any worker.
Destination durability, source pins, and the allocation
bitmap retirement still order its cold-free return;
UUID and extent dependencies follow the same source-block lifetime.

Promotion and retirement are separate phases. A successful scan can leave
obsolete records charged to the source until their successors' commit
retirements settle. The cleaner remembers completed scans while the relevant
state remains unchanged, checks retirement conditions in memory, and retains
any outstanding destination durability obligations. Accounting or dependency
progress permits another scan; rollback that restores earlier winners also
invalidates remembered scans before those winners can be overlooked.

A Tx block whose records, or the separately stored long keys they name, cannot
be read or decoded stays allocated together with the commit decisions it needs.
The cleaner logs the failure, counts it, leaves that block alone for one
cooldown, and goes on with the other blocks, so damage to one block does not
refuse later grouped writes. The shutdown drain reads the block once more
without waiting for the cooldown. If that fails too, no shutdown checkpoint is
published, and the next start scans every allocated block and refuses to serve
until the block is readable again.

Each worker keeps one transaction append stream. Its last 512 KiB are for commit
records; deletions and moved commit records may use a quarter of that. If a
worker has no room for a commit record and cannot get a block, another worker
with room writes the record. The active append block does
not count toward the reported sealed Tx-record backlog. That backlog describes
cleanup work rather than a write-admission limit. A sealed block can return its
staging buffer after flushing and releasing read pins while its physical
allocation remains protected by transaction dependencies. Writers can reuse
that memory for a new physical block without awaiting reclamation of the old
block; the buffer pool and allocator enforce their actual capacity limits.

Sealing a block and releasing a transaction's final writer lease request one
coalesced background cleaner. It continues while sealed work remains, backing
off when leases, pins, or retryable failures prevent progress. The pause grows
from 50 ms to one second while rounds free nothing, and is one second while a
block is unreadable. A newly sealed block ends it. Periodic flush also starts
pending cleaning, including progress originating outside a worker. Standalone
grouped writes request this work without joining its completion; serious cleaner
errors remain observable by subsequent standalone grouped writes. Online
cleaning can be disabled through its runtime configuration.

Transaction receipts hold a shared lease until the transaction can no longer
append. The cleaner first observes released leases, then takes a second
worker-wide snapshot of block membership and commit decisions. That ordering
makes the membership of eligible transactions complete even when
workers append concurrently. A final snapshot after promotion confirms that
no live tagged winner still needs each decision. Online cleaning yields to
shutdown between record relocations, retaining the source allocation and any
outstanding destination durability fences. Shutdown joins queued and running
background cleaner work before freezing append streams. The shutdown flush
makes staged copies durable before publishing its clean-shutdown proof. When a
shutdown checkpoint is enabled, worker 0 ignores the online cooldown and
completes this lifecycle to a fixed point after commit and flush drain;
failure skips the checkpoint rather than weakening cold recovery.

## Crash-consistency invariants and failure behavior

- A block header is the commit marker for exactly its advertised data prefix;
  the data is synchronized before the selected header slot.
- An allocation bit is set before a block is handed to a writer, and a reused
  cold block's stale header is synchronized to zero before that bit is set.
- A source allocation bit is cleared only after all live relocations have
  durable destinations and all physical pins have drained.
- Extent children become durable before a manifest root can reference them,
  and dependent extents outlive every root record that can still recover.
- Tagged transaction records survive only with a global durable commit
  decision; a missing decision drops the complete transaction at recovery,
  together with the ordinary writes that replaced its records before the
  decision was durable.
- Database and partition epochs are persisted before logical invalidation is
  published, so recovery cannot resurrect a detached population.
- A replica handoff belongs to the target-local epoch returned by its reset;
  logical control-plane epochs never substitute for the storage epoch that
  filters recovery.
- Recovery considers an expired or tombstone winner before older versions;
  cleanup cannot remove its suppression while an older live record remains.
- Meta-managed active expiration carries the exact finite lease capability to
  the storage mutation boundary; deadline expiry, revocation, or replacement
  cannot be bypassed by work queued under an older grant.
- Allocation epochs accompany physical references, reads, accounting, and
  relocations so delayed work cannot affect a later incarnation of one block.
- Fixed-metadata and storage write ambiguity is fail-stop. The first worker or
  node-global writer failure sets one process-wide, irreversible latch and
  immediately fences request serving; no worker continues foreground
  allocation or append after observing it. Worker zero reports that latch to
  the cluster node controller, which withdraws storage readiness and joins
  replication capabilities before the process can claim a completed loss
  barrier. An uncertain cleanup result stops the server without writing a
  clean-shutdown checkpoint. Restart recovery is the only path that can select
  and reopen a provably valid durable state.
- Checkpoint blocks become reachable only after all index chunks and their
  discovery bitmap are durable and the generation root is published. Startup
  consumes a generation before using it, so a later crash cannot reuse a
  snapshot from before that process ran.
- A durable Function catalog is exposed only through a common system-state
  root; a promotion base refers to the exact local catalog and population
  tokens committed in that same manifest lineage.
- Full-sync invalidation is durable before population replacement begins. A
  valid catalog root cannot make an interrupted target readable until the
  matching population and catalog readiness commit completes.

## Observability and verification

The engine exposes durability status, per-device capacity and available block
metrics, filesystem free space for regular-file devices, and Defrag, Tomb
Raider, transaction-cleaner, and transaction-commit coordinator totals. INFO
STATS reports commit batch and transaction counts, input and merged fences,
total queue depth, per-worker peak queue depths, backpressure waits, and the
4096-receipt per-worker watermark.
Prometheus also aggregates Bycorf's completed storage read, write, and
`fdatasync` counters and publishes server readiness; recovery reports periodic
progress in the log. Runtime configuration can pause or pace defrag and select
Tomb Raider off, interval, or daily scheduling. Engine snapshots are collected
on the worker or allocator that owns the underlying mutable state.

Current test evidence includes:

| Test | Evidence |
|---|---|
| `tests/storage_format_test.cpp` | Label, metadata, system-state root, block, record, extent, and transaction encoding; version/CRC rejection; A/B winner and torn-slot fallback |
| `tests/multi_exec_e2e_test.cpp` | Function LOAD/RESTORE/DELETE/FLUSH durability and startup recovery |
| `tests/storage_capacity_test.cpp` | Existing-file requirement, alignment and minimum capacity, persisted capacity, expansion membership, foreign-device rejection, and explicit reset |
| `tests/extent_recovery_e2e_test.cpp` | External keys and values, manifest/extent recovery, reclamation, and repeated worker-count changes |
| `tests/flushdb_reclaim_e2e_test.cpp` | Full-device FLUSHDB reclaim, paused-defrag exhaustion and resume, expiry escape valve, legacy header recovery, and a crash after durable defrag source retirement |
| `tests/ttl_e2e_test.cpp` | TTL mutation, disk-resident rewrite, expired/live restart behavior, and extent-backed values |
| `tests/tomb_raider_e2e_test.cpp` | Runtime scheduling, retain/reap behavior for buried persistent or expired values, user OFF completion semantics, population-change drains, and FLUSH generation invalidation |
| `tests/multikey_e2e_test.cpp` | Bounded disk MGET waves, commit batching and fence merging, transaction-block retirement, recovery, FLUSHDB invalidation, rollback, and retry |
| `tests/atomicity_stress_e2e_test.cpp` | Overlapping multi-key serializability and recovery after a graceful durability drain |
| `tests/list_e2e_test.cpp` | Function-catalog body/root/runtime crash windows, multi-device torn-root fallback, and shielded expired-winner behavior under an injected recovery clock rollback |
| `tests/buffer_pool_test.cpp` | Reuse of a waiting storage write-buffer acquisition |
| `tests/grouped/hash_test.cpp` | Group codecs, incremental routing, mutation planning and transaction-adjudicated recovery-model validation |
| `tests/grouped/object_index_test.cpp` | Side-index identity, copy-on-write updates, retirement markers, pre-admitted publication and retained-memory rollback |
| `tests/grouped/recovery_e2e_test.cpp` | Real grouped disk images, child/outer decisions, physical corruption, worker reassignment, GC crash windows, snapshots and graph detachment |
| `LargeHashDurabilityE2eTest` in `tests/list_e2e_test.cpp` | Large Hash extent-write and GC crash recovery, bounded-device reclamation, and RESP OOM atomicity; dedicated grouped suites also cover graph publication and relocation boundaries |
| `tests/device_affinity_test.cpp` | SPDK controller quota and qpair-owner planning across balanced, weighted, and controller-heavy layouts |

## Known gaps and documentation limits

- Reset zeroes only fixed metadata and does not securely erase the data region.
  Current tests do not prove crash-safe stale-media sanitization between bitmap
  activation and first flush for reset media or a reused zero-label added
  device. Operators should provision genuinely empty added media when that
  property matters.
- Storage persists partition/database epochs, population scope and a one-use
  shutdown certificate, but not a Meta-managed ready token or Data control
  authority. Meta control reconnects after every boot, but neither
  its full desired state nor its leases are restored from the data device;
  recovered records alone never authorize cluster serving. A durable
  incomplete-full-sync fence also survives recovery and prevents a mixed
  population from becoming visible.
- The `tx-commit-append` crash hook exists to isolate a transaction after all
  tagged data is durable but before its decision is appended, but no current
  test arms that named hook directly.
- Storage-specific tests use regular files. Raw-device and SPDK behavior is
  implementation-backed but lacks equivalent end-to-end coverage here.
- Expansion tests validate labels, ordering, and set membership, but do not
  perform a data-bearing multi-device expansion and recovery sequence.
- A successful ordinary command or background transaction commit is not an
  implicit synchronous durability fence. Callers that require one must use the
  exposed durability state or a higher-level operation that explicitly drains
  it.
- Replication frame structures share the format source file, but the native
  replication backlog is process-local and is not part of primary recovered
  storage. Its lifecycle belongs in the replication architecture document.

## Related documents

- [System overview](01-overview.md)
- [Transaction coordination](03-transaction-coordination.md)
- [Replication](05-replication.md)
- [Shutdown index checkpoints](06-shutdown-index-checkpoints.md)
- [Recovery metadata layout](../design-docs/recovery-metadata-design.md)
- [Worker-count-independent storage ownership](../design-docs/storage-block-ownership.md)
- [Multi-device storage](../operations/multi-device-storage.md)
- [Tomb Raider scheduling](../operations/tomb-raider.md)
- [Running with SPDK](../operations/spdk-storage.md)

The linked design documents are historical references, while the operations
documents are procedural guidance. This focused architecture document and
current source code are authoritative for present storage behavior.

## Source map

| Claim | Repository source |
|---|---|
| Compact Hash and Set reply dispatch, borrowed views and physical lease lifetime | `src/redis/command.cpp`, `src/redis/hash_command.cpp`, `src/redis/set_command.cpp`, `src/storage/engine/read.cpp`, `tests/compact_hash_reply_test.cpp` |
| Public lifecycle, routing, typed operations, locked transaction contract, snapshots, epochs, maintenance, and durability interfaces | `include/lavik/storage/engine.h` |
| Worker, partition, block, append-stream, allocator, recovery, and background-maintenance state | `src/storage/engine/impl.h` |
| Runtime index representation, shared entry arena, runtime key digests, and asynchronous entry-identity validation | `include/lavik/storage/scan_hash_map.h`, `include/lavik/storage/format.h`, `src/storage/format.cpp`, `src/storage/engine/impl.h`, `src/storage/engine/init.cpp`, `src/storage/engine/write.cpp`, `src/storage/engine/flush.cpp` |
| Compact and grouped Hash/Set serving, group identity and object side index | `src/storage/engine/hash_tree.cpp`, `src/storage/engine/hash_codec.cpp`, `src/storage/engine/grouped/hash.cpp`, `src/storage/engine/grouped/object_index.cpp`, [Grouped collections](09-grouped-collections.md) |
| Compact physical index representation shared by user-key and group-location indexes | `include/lavik/storage/detail/record_location.h`, `include/lavik/storage/detail/record_index.h` |
| Persistent constants, device and block IDs, A/B metadata pages, record and extent layouts, and checksums | `include/lavik/storage/format.h`, `src/storage/format.cpp` |
| Checkpoint serialization, bitmap validation, generation publication and consumption, fallback, and block retirement | `src/storage/engine/checkpoint.cpp`, `src/storage/engine/flush.cpp`, `src/storage/engine/recovery/startup.cpp`, `src/storage/engine/recovery/scan.cpp` |
| System-state manifest, catalog COW extents, full-sync fence, population token, promotion base, and one-use shutdown certificate | `src/storage/engine/system_state.cpp`, `include/lavik/storage/engine.h` |
| Aligned buffer ownership, arena range allocation, registered-I/O fallback, chunked reads, and cross-worker lease return | `include/lavik/storage/buffer_pool.h`, `bycorf/include/bycorf/base/tlsf_range_allocator.h`, `src/storage/buffer_pool.cpp`, `src/storage/engine/read.cpp` |
| Storage-path probing, device-set validation and expansion, controller/qpair affinity, metadata load, native-thread finalization, and shutdown flush | `src/storage/engine/init.cpp`, `src/storage/data_file_lock.cpp`, `src/storage/engine/device_affinity.h`, `src/storage/engine/impl.h` |
| Device-owner allocation, bitmap activation and cold-free retirement, epoch mirroring, reserves, and allocator fail-stop behavior | `src/storage/engine/alloc.cpp` |
| Temporary Redis export block allocation, framed command stream, readback, release, and restart discard | `src/storage/engine/redis_export_backlog.cpp`, `src/storage/engine/recovery/scan.cpp` |
| Worker initialization, parallel block scans, transaction decisions, winner selection, grouped reconstruction, live accounting and expiry repair | `src/storage/engine/recovery/startup.cpp`, `src/storage/engine/recovery/scan.cpp`, `src/storage/engine/recovery/apply.cpp`, `src/storage/engine/recovery/grouped.cpp`, `src/storage/engine/recovery/accounting.cpp`, `src/storage/engine/recovery/expiration.cpp` |
| Append streams, mutation precondition, extent construction, WATCH/index publication, replacement accounting, transaction fences, commit batching and backpressure, commit decisions, caller wait policy, and rollback | `include/lavik/storage/engine.h`, `src/storage/engine/write.cpp`, `src/storage/engine/hash_tree.cpp`, `src/redis/command.cpp`, `src/redis/list_command.cpp`, `src/redis/sort_command.cpp` |
| Worker-sharded retained-memory admission and ownership, detached-index reclaim, client-buffer quotas, full-sync reservations, and RDB snapshot admission failure | `include/lavik/memory.h`, `src/memory.cpp`, `include/lavik/retained_allocator.h`, `include/lavik/storage/scan_hash_map.h`, `src/storage/engine/replication.cpp`, `src/storage/engine/backup.cpp` |
| Staged and disk reads, bounded BatchGet waves, validation, pins, relocation retry, external-value assembly, and disk-backed reply leases | `src/storage/engine/read.cpp`, `include/lavik/storage/engine.h` |
| Periodic flush snapshots, data-before-header ordering, alternating header commits, dirty-tail ordering, and retirement settlement | `src/storage/engine/flush.cpp` |
| Extent reclaim, defrag candidate selection, relocation durability fences, source retirement, and pacing | `src/storage/engine/defrag.cpp` |
| Lazy and active expiration, permanent and finite authority capabilities, nestable quiescence, durable tombstones, and the full-device escape valve | `include/lavik/storage/engine.h`, `src/storage/engine/expire.cpp`, `src/cluster/node_control.cpp`, `src/replication/replication.cpp` |
| Tombstone and shielding mark/sweep/reap lifecycle, storage-owned scheduling, population eligibility, and generation-checked FLUSH concurrency | `include/lavik/storage/engine.h`, `src/storage/engine/tomb_raider.cpp`, `src/storage/engine/recovery/startup.cpp`, `src/storage/engine/init.cpp`, `src/storage/engine/flush_db.cpp`, `src/replication/replication.cpp`, `src/replication/redis_replication.cpp` |
| Durable database and replica-partition epoch advance, bounded index detach, replica reset/promotion/abort, and detached-index reclaim | `src/storage/engine/flush_db.cpp`, `src/storage/engine/replication.cpp` |
| Transaction-block promotion, commit-decision lifetime, and cold retirement | `src/storage/engine/tx_cleaner.cpp` |
| Device, durability, recovery, storage-I/O, Defrag, Tomb Raider, and transaction-cleaner observability | `include/lavik/storage/engine.h`, `src/storage/engine/metrics.cpp`, `src/storage/engine/recovery/scan.cpp`, `src/metrics.cpp` |
| Format, capacity, catalog recovery, crash-window, expiration, reclamation, transaction-cleaner, and buffer-pool verification | `tests/storage_format_test.cpp`, `tests/storage_capacity_test.cpp`, `tests/multi_exec_e2e_test.cpp`, `tests/extent_recovery_e2e_test.cpp`, `tests/flushdb_reclaim_e2e_test.cpp`, `tests/ttl_e2e_test.cpp`, `tests/tomb_raider_e2e_test.cpp`, `tests/multikey_e2e_test.cpp`, `tests/atomicity_stress_e2e_test.cpp`, `tests/list_e2e_test.cpp`, `tests/buffer_pool_test.cpp` |
