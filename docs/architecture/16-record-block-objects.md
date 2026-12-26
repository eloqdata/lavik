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

Generation-scoped record fragments use
`blocks/<generation>/<device_id>/<local_slot>/<offset>`. The durable device
label and physical slot identify the same object across ordinary restarts.
The fragment body is the encoded header slot followed by the data from that offset to
the header's committed boundary. The first data offset is 8192. Subsequent
offsets and header sequences advance contiguously. The archive of a running
server repeats a request after a transient failure, with growing pauses for up
to two minutes. Flushes wait during that time. A fragment or marker PUT is
repeated with the same key and bytes even if an earlier attempt got no answer.
A DELETE is repeated only if the earlier attempt was refused or never sent,
because one still in flight could arrive after the key's next version. The PUT
of a device page carries `If-Match` with the ETag of the version it replaces, so
one that arrives late fails. After an attempt without an answer or a 412, the
archive reads the page: if it holds the new bytes, the attempt had arrived,
otherwise the PUT is repeated with the ETag just read. This relies on one writer
for each archive. At startup, two PUTs to a temporary object `probe/<run_uuid>`,
one with its ETag and one with an ETag that no version has, show whether the
service honors the condition. This happens before an initial `CURRENT` is
published, and outside the archive's keys because an unanswered PUT can arrive
after a later start. If the service does not honor the condition, or refuses the
temporary object, page PUTs are unconditional and follow the rule for a DELETE.
A fragment key gets a next version only after its block has been retired and the
slot reused, and the archive relies on no PUT staying in flight that long. Any
other request error stops the writer.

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

When object storage is enabled, the storage engine writes synced epoch pages
and committed system-root slots to the server's database archive. During live
operation the device owner serializes updates to each physical slot through
retries and exclusively owns that slot's cached ETag. The archive
maps the original device and offset to an object in the current generation
and submits the PUT through its configured provider. The scan bitmap is local
to each disk. Before a local record stream first writes a staging buffer, the
owner creates an empty `blocks/<generation>/wal/<run_uuid>/<device_id>/<local_slot>`
object. The marker covers every flush until the sealed or yielded buffer has
finished uploading. The writer queues marker deletion on its worker and can
release the buffer as soon as readers unpin it. Single-write extents queue the
same cleanup after publication. Reopening or retiring that slot waits for its
previous DELETE. Shutdown drains each worker's cleanup queue.

Retirement opens a marker before persisting the cleared allocation bit. It
deletes the remote fragments and then the marker outside the device allocator
lock. Only after both succeed does the allocator return the slot to its free
pool. A terminal retirement error stops allocation. The run UUID isolates a
restarted writer from delayed marker deletes by its predecessor.

## Object storage generations

A [generation catalog](../../include/lavik/object_store/generation.h) occupies
one database's bucket or container. Each conversion registers its immutable
layout at `generation/<uuid>` before writing any `blocks/<uuid>/`
objects. Once the caller has uploaded all required objects, it publishes the
UUID at `CURRENT`. Initial publication uses create-if-absent. Replacement
uses the ETag read with the previous UUID. An ambiguous publication is
reconciled by reading `CURRENT` again.

The [device layout](../../include/lavik/object_store/device_layout.h) records
capacity and placement weight for each persistent device ID in ascending order.
The encoding starts with `lavik-layout-v1`, followed by a decimal CRC32C
and newline-terminated `device_id capacity_blocks weight` rows. Restore uses
the target weights to distribute blocks across available data slots, skipping
metadata and exhausted disks. A block's object key always names its physical
slot on the devices belonging to that generation.

Offline maintenance has exclusive ownership across conversion and collection.
After readers and writers of obsolete generations have stopped, collection
lists every page under `generation/` and retains the published UUID. An
empty continuation token establishes completion, including after short or
empty pages. For each obsolete or abandoned generation it drains bounded
batches of block keys and confirms the prefix is empty before deleting its
registration. The registration makes interrupted collection discoverable on
restart. Collection requires a valid, registered `CURRENT`; abandoned initial
conversions can be collected after the first successful publication.

Local restore and layout conversion are mutually exclusive offline operations.
Each accepts regular files and Linux block devices in any combination. Target
capacity is measured in Lavik blocks, independently of logical sector size.
Each exits before the server starts accepting requests. Both read the published
layout, epochs and highest common system-state root. Both discover blocks by their first
fragment and build the target scan bitmaps from the installed blocks. Local restore adopts the archive's
storage-set identity on matching blank disks and installs each block in its
original device and slot. It preserves extent references and reads CURRENT
again before releasing the local restore marker. Even a matching CURRENT
cannot prove completion of a local restore because this path only reads the
archive. Native startup rejects that marker until a local restore finishes.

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
A baseline can store a complete
committed block prefix at its first offset with its original header sequence.
Subsequent increments extend that boundary. The lowest-ID disk records the
bound generation. Ordinary starts and stops preserve that binding. Opening
tracked storage paths without a provider marks them detached before native writes,
including through SPDK. Reattachment publishes a complete baseline from the
local allocation bitmaps into a new generation before switching CURRENT.
An interrupted baseline can be retried from the local disks. On every restart
of a bound generation, the provisioner lists all pages under its `wal/` prefix, checks
marked slots against the local allocation bitmap and committed headers,
repairs missing flushes, synchronizes fixed metadata, and removes retired fragments
before enabling normal publication. After admission closes, outstanding writes
and uploads drain and the workers stop. Shutdown synchronizes final fixed
metadata and removes remaining slot markers. A block is visible in the archive while its
first fragment exists. Retirement deletes that fragment first, then drains the
remaining offsets before the local slot can be reused. Restart cleans up
headless tails before republishing any locally committed block at the same ID. The initial baseline becomes visible
only after all durable local dependencies and metadata have been uploaded.
