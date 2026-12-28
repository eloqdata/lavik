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

# Record and transaction block flush objects

A storage engine embedding can attach separate asynchronous publishers to the
ordinary record stream and the transaction stream. After both local syncs,
the flusher lends the selected publisher the encoded 4 KiB header slot and
the new aligned bytes. Staging remains pinned and the store lock is released.
The ordinary publisher may receive concurrent calls for different blocks on
the same worker. Each block's next fragment waits for its previous PUT, and
its flush-window position stays occupied until the sealed tail is published.
Flush completion waits for the publisher. A terminal error latches the
writer's flush failure even though the local block is already durable.

The dependency publisher covers indirect-key records and single-object payload
extents. Extent objects carry the exact logical payload and its on-disk CRC
policy. Publication completes before a referencing record or system-state root
can advance.

Transaction blocks carry both tagged participant values and keyless
`kTxCommit` decisions. The transaction publisher must route every allocation
in that stream and await its remote PUT. Each worker advances its durable
byte boundary after the callback succeeds. The commit coordinator waits for
all participant boundaries before it appends the decision, including when
the participants live on different workers. A terminal participant upload
failure therefore prevents the decision append. If the decision PUT loses
its response, the service may already hold it, with all its participant
record prefixes. Foreground Redis acknowledgement continues to follow the
command's existing commit-queue policy.

## Allocation identity and retries

The writable layout stores immutable fragments at
`blocks/<generation>/<device_id>/<local_slot>/<allocation_epoch>/<offset>`.
The body contains the encoded header slot followed by the data up to its
committed boundary. The first offset is 8192. A baseline can store a complete
committed prefix there with its original header sequence. Subsequent offsets
and header sequences advance contiguously. Retries use identical bytes.

Each device owner reserves ranges of up to 2^18 epochs by advancing
`blocks/<generation>/meta/<device_id>/epoch-watermark` with an ETag condition
before assigning any epoch in the range. A new generation starts at the
largest relevant local epoch. Restart and ambiguous reservations abandon
unused epochs. This prevents reuse even when the highest assigned epoch has
disappeared from every local header. The 53-bit runtime identity limit applies
to the high end of the range.

The same device prefix holds `tomb/<page_index>`. Each 4 KiB page stores the
highest retired epoch for 507 consecutive slots. The watermark and tombstones
use checksummed metadata pages with advancing sequences. Baseline publication
creates every page. A missing required page fails the operation. The device
owner loads tombstone pages on demand and serializes changes per page. Restore
ignores fragments at or below the slot's tombstone and rejects two live
epochs for one slot.

The server requires a single writer and verifies conditional PUT support
under `probe/<uuid>` before publishing. Mutable pages use create-if-absent
or the current ETag. A lost reply or failed condition invalidates the cached
version so the retry reads the service's bytes first. Live requests retry
transient failures with increasing delays for up to two minutes. Pending
flushes retain their buffers, bounding memory and slowing writers.

A reader enumerates a quiesced block prefix using either the [S3](14-s3-object-client.md)
or [Azure Blob](15-azure-blob-client.md) adapter. It checks offsets in numeric
order, each slot's CRC, sequence, block kind, allocation identity and data
length, and assembles at most one 8 MiB block. The header CRC covers the slot. Records
retain their original data-checksum policy. A gap before a listed fragment
invalidates the image. Determining whether a whole trailing flush or another
block is absent requires information outside that block's objects.

An offline provisioning thread installs the validated image into a free
data slot on an exclusively owned, freshly formatted file or block device. It uses the
target label and scan bitmap, clears stale headers before slot activation,
syncs the data, and publishes the last encoded header in the slot selected by
its sequence. A cold start discovers the restored block through the ordinary
[recovery scan](04-storage-and-recovery.md#startup-and-recovery).

## Local reconciliation and retirement

With archiving enabled the device owner mirrors synced epoch pages and
committed system-root slots at their original A/B offsets. Both bitmaps
remain local. During normal service the [checkpoint bitmap](06-shutdown-index-checkpoints.md)
tracks pending archive work. Before the first local flush of an allocation
the owner durably sets its bit. The bit covers every append, including across
buffer yields. Sealing queues a local clear after the last upload completes.
Single-write extents queue the same clear after their upload.

Retirement waits for a previous clear, sets the bit again, then persists the
cleared allocation bit. The owner keeps the old header and withholds the slot
from allocation until the tombstone and subsequent local clear are durable.
The tombstone PUT runs outside the allocator lock. A terminal failure stops
reuse. Background deletion addresses only the retired epoch. A late PUT or
interrupted deletion can leave unreachable objects until generation collection.

## Object storage generations

A [generation catalog](../../include/lavik/object_store/generation.h) occupies
one database's bucket or container. Each conversion registers its immutable
layout at `generation/<uuid>` before writing any `blocks/<uuid>/`
objects. Once the caller has uploaded all required objects, it publishes
`CURRENT`. Its body contains the generation UUID, one newline and a fresh
writer UUID. Readers also accept a legacy generation UUID alone. Initial
publication uses create-if-absent. Replacement requires the observed ETag.
If the PUT result is uncertain, the publisher reads back `CURRENT`. It
continues only when both UUIDs match the exact bytes it sent and the ETag is
nonempty and new.

Before resuming writes to the same generation, the server conditionally
refreshes the writer UUID. This changes even a content-derived ETag and
invalidates any outstanding publication that used the previous version.
A failed or ambiguous refresh stops startup before repair or admission.
The next attempt reads `CURRENT` and must win its own conditional write.
This protects against delayed requests under the single-writer rule.

The [device layout](../../include/lavik/object_store/device_layout.h) records
capacity and placement weight for each persistent device ID in ascending order.
The writable encoding starts with `lavik-layout-v2`, followed by a decimal CRC32C
and newline-terminated `device_id capacity_blocks weight` rows. Readers also
accept `lavik-layout-v1`, whose keys omit the allocation epoch and whose first
fragment determines visibility. Opening a legacy archive for writing publishes
a complete new generation from local disks. Restore uses
the target weights to distribute blocks across available data slots, skipping
metadata and exhausted disks. A block's object key always names its physical
slot on the devices belonging to that generation.

When publishing from the original disks, server startup and offline reweighting
upload the complete baseline, sync the local binding and then conditionally
switch `CURRENT`. A failed switch leaves the binding in place because the PUT
can still arrive. On restart a matching generation can resume after the writer
refresh, even if the publisher died before receiving the reply. A missing or
different generation in the same compatible archive requires a fresh baseline.

Server startup leaves obsolete generations for offline collection, so cleanup
failures cannot delay startup or force a repeat upload. Offline conversion
owns the archive exclusively and collects after publication. Running conversion
on the published storage set with unchanged weights performs collection
without publishing a new generation.

After readers and writers of obsolete generations have stopped, collection
lists every page under `generation/` and retains the published UUID.
Before deleting any candidate, collection conditionally refreshes the
writer UUID. If an outstanding switch won the race, collection aborts
without deleting objects. An empty continuation token establishes completion,
including after short or empty pages. For each obsolete or abandoned
generation it drains bounded batches of block keys and confirms the prefix
is empty before deleting its registration. The registration makes interrupted
collection discoverable on the next offline run. Collection requires a valid,
registered `CURRENT`. Abandoned initial conversions can be collected after
the first successful publication.

Local restore and layout conversion are mutually exclusive offline operations.
Each accepts regular files and Linux block devices in any combination. Target
capacity is measured in Lavik blocks, independently of logical sector size.
Each exits before the server starts accepting requests. Both read the published
layout, epochs and highest common system-state root. Both discover blocks by their first
fragment and build the target scan bitmaps from the installed blocks. Local restore adopts the archive's
storage-set identity on matching blank disks and installs each block in its
original device and slot. It preserves extent references and verifies both
the generation and the ETag of `CURRENT` again before releasing the local
restore marker. A matching `CURRENT` alone cannot prove completion of a local
restore because this path only reads the archive. Native startup rejects
that marker until a local restore finishes.
A completed local restore leaves the disks detached. The next archived start
publishes a new generation so a delayed tail from the original writer cannot
alter the restored image.

Layout conversion assigns the archived blocks to available physical slots
in target weight order. It rewrites physical extent references in records and
the Function catalog manifest, recomputes their checksums, and
preserves transaction IDs and commit decisions. The target starts with a cold
scan. Checkpoint indexes describe positions in the old storage set and are
discarded. A conversion keeps placement metadata in memory and processes one
block image at a time.

Before overwriting target data, the layout converter records the candidate UUID and
a restoring flag on the lowest-ID target disk. Native startup rejects that
set. A retry reads CURRENT again and stages all blocks into a fresh candidate.
After staging it writes the target scan bitmaps, epochs and system root.
The root occupies the same generation-selected A/B slot on every disk, so a
partial first native commit still leaves a common root for recovery. Once
all local and remote writes complete, it conditionally switches CURRENT and
marks the target complete. CURRENT matching the candidate proves publication
if a crash interrupted the local completion write. On the original disks, changing weights
publishes new placement weights, so physical slots and their references stay
valid on either side of publication.

Offline provisioning owns local file and block-device access on its calling thread. A
dedicated Bycorf worker runs the same S3 or Azure requests used by live flush
callbacks. The provisioner awaits each response without blocking a data worker.
Credentials and TLS trust are prepared before network work. New connections
resolve the configured hostname while preserving it for signing and TLS verification.

With a configured provider the server reads CURRENT before preparing local
devices. An existing generation must match the storage-set identity and disk
geometry. A replacement RDB can reset local devices only for a fresh archive.
The lowest-ID disk records the bound generation. Ordinary starts and stops
preserve that binding. Opening tracked storage without a provider marks it
detached before native writes, including through SPDK. Reattachment publishes
a complete baseline from local allocations into a new generation before
switching CURRENT. An interrupted baseline can be retried from local disks.

A bound restart reads local dirty pages. For each marked allocation, the two
header slots normally identify the last fragment, the only upload that can
still be missing. An ambiguous previous boundary requires checking that
allocation's chain.

The dirty bit can precede the first commit. With both headers zero, the slot
remains available for native recovery. If the first header is invalid and
nonzero while the second is zero, reconciliation lists only that physical
slot across all epochs in the bound generation. Native recovery can reclaim
it only if no fragment survives tombstone filtering. A live fragment, a
failed check, or any other nonzero header pair with no valid copy stops
startup. A new baseline lacks this evidence and rejects any nonzero pair
with no valid copy.

The provisioner repairs data before syncing fixed metadata,
then replays pending retirements from the preserved headers of marked free
slots. Startup consumes the bitmap after successful repair. No generation-wide
listing is needed. A remote-only restore has no access to this local bitmap
and can recover only the uploaded prefixes. Shutdown drains uploads, clears
and retirements before publishing a checkpoint, then mirrors final fixed pages.
