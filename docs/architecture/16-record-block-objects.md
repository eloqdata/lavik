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

`RecordBlockObjects` binds a caller-assigned remote ID to one source block
allocation. The owner reserves a fresh ID, routes that allocation's flushes
in order on one worker, and retains its objects through restore. The object
key ends in the decimal remote ID, an underscore and the decimal starting offset.
A generation-scoped writer and reader use the prefix `blocks/<uuid>/`.
The unscoped constructor addresses existing keys at the bucket or container root.
Its body is the encoded header slot followed by the data from that offset to
the header's committed boundary. The first data offset is 8192. Subsequent
offsets and header sequences advance contiguously. A timed-out PUT gets one
retry with the same key and bytes. A terminal request error stops the writer.

A reader enumerates a quiesced remote ID using either the [S3](14-s3-object-client.md)
or [Azure Blob](15-azure-blob-client.md) adapter. It checks offsets in numeric
order, each slot's CRC, sequence, block kind, allocation identity and data
length, and assembles at most one 8 MiB block. The header CRC covers the slot. Records
retain their original data-checksum policy. A gap before a listed fragment
invalidates the image. Determining whether a whole trailing flush or another
block is absent requires information outside that block's objects.

An offline provisioning thread installs the validated image into a free
data slot on an exclusively owned, freshly formatted raw device. It uses the
target label and scan bitmap, clears stale headers before slot activation,
syncs the data, and publishes the last encoded header in the slot selected by
its sequence. A cold start discovers the restored block through the ordinary
[recovery scan](04-storage-and-recovery.md#startup-and-recovery).

When object storage is enabled, the storage engine writes synced epoch pages
and committed system-root slots to the server's database archive. The archive
maps the original device and offset to an object in the current generation
and submits the PUT through its configured provider. The scan bitmap is local
to each disk. During reclamation the allocator persists the cleared bit, awaits remote
retirement if configured, then returns the slot to the free pool. A terminal
retirement error stops allocation. After a crash, the allocator rebuilds its
free slots from the local bitmap. An archive writer must reconcile any
remaining remote fragments for those slots before starting workers.

## Object storage generations

A [generation catalog](../../include/lavik/object_store/generation.h) occupies
one database's bucket or container. Each conversion registers its immutable
layout at `generation/<uuid>` before writing any `blocks/<uuid>/`
objects. Once the caller has uploaded all required objects, it publishes the
UUID at `CURRENT`. Initial publication uses create-if-absent. Replacement
uses the ETag read with the previous UUID. An ambiguous publication is
reconciled by reading `CURRENT` again.

A [device layout](../../include/lavik/object_store/device_layout.h) assigns
remote IDs starting at zero to the data slots in a generation. The v1 encoding
starts with `lavik-layout-v1`, followed by a decimal CRC32C of the device rows
and one `device_id capacity_blocks weight` row per device in ascending label ID
order. Each line ends in a newline. Numbering skips each device's fixed metadata
area, so data slot zero is the first usable slot on that disk. Weights are positive and default to one.

Weights are normalized by their greatest common divisor. The sum of the
normalized weights fixes the width of every round.
Each device receives a contiguous range in persistent device ID order. Its
range begins at the sum of the preceding devices' normalized weights. For
weights 3, 1 and 1, IDs 0 through 4 map to A0, A1, A2, B0, C0, and IDs 5
through 9 map to A3, A4, A5, B1, C1. If B has only one data slot, ID 8 is
unused and C1 still maps to 9. The allocation bitmap and remaining disk capacity never change
the numbering of other slots. Once published, a generation retains its geometry
and numbering rule across restarts. A conversion can load the source and
destination layouts independently and assign fresh IDs at the target.

Offline maintenance has exclusive ownership across conversion and collection.
After readers and writers of obsolete generations have stopped, collection
lists every page under `generation/` and retains the published UUID. An
empty continuation token establishes completion, including after short or
empty pages. For each obsolete or abandoned generation it drains bounded
batches of block keys and confirms the prefix is empty before deleting its
registration. The registration makes interrupted collection discoverable on
restart. Collection requires a valid, registered `CURRENT`; abandoned initial
conversions can be collected after the first successful publication.

The [block image API](../../include/lavik/object_store/record_block_objects.h) has
single-allocation scope. Install every required image from the same quiesced
namespace before starting the target. Cold recovery uses the original txid and
commit decision to keep or discard tagged versions across the installed
blocks. The publisher orders the record streams. Establishing dataset-wide
completeness and restoring epochs, indirect keys and extents remain separate
requirements.

Offline provisioning owns local raw-device access on its calling thread. A
dedicated Bycorf worker runs the same S3 or Azure requests used by live flush
callbacks. The provisioner awaits each response without blocking a data worker.
Credentials, TLS trust and the dial address are prepared before network work.

With a configured provider the data server binds the generation to the local
storage-set identity before worker recovery. A baseline can store a complete
committed block prefix at its first offset with its original header sequence.
Subsequent increments extend that boundary. At local restart the offline
scan compares block allocation, contents and header sequence, retransmits a
missing last flush, synchronizes fixed metadata, and prunes retired objects
before enabling normal publication. A block is visible in the archive while its
first fragment exists. Retirement deletes that fragment first, then drains the
remaining offsets before the local slot can be reused. Restart cleans up
headless tails before republishing any locally committed block at the same ID. The initial baseline becomes visible
only after all durable local dependencies and metadata have been uploaded.
