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

# Multi-Device Storage

Lavik can use multiple local files or raw block devices for online data.
Embedders can publish ordinary and transaction blocks through the
[object mirror](../architecture/16-record-block-objects.md). A database restore installs the published generation on offline data files or block devices.

## Configuration

Repeat `--data-file` once per existing regular file or block device. Lavik
does not create, extend, truncate, or preallocate storage paths during startup.
Regular files should be provisioned explicitly by the deployment layer, for
example with `fallocate`.

```text
fallocate -l 1T /var/lib/lavik/data-0
fallocate -l 2T /var/lib/lavik/data-1
lavik \
  --data-file /var/lib/lavik/data-0 \
  --data-file /var/lib/lavik/data-1
```

A fresh regular file must be an 8 MiB multiple. A fresh raw block device uses
all complete 8 MiB blocks and ignores a tail smaller than one block. Capacity
cannot exceed 1 PiB per device. Initialized paths use the capacity persisted in
their device label: a smaller backing object is rejected, while newly added
tail capacity is ignored until online expansion has an explicit design.

Every device must have room for fixed metadata, an eight-block defrag reserve,
and at least one foreground data block. With the current metadata layout this
makes 80 MiB the minimum size of every device. A fresh set represents an absent
durable Function catalog as the canonical empty catalog, so it does not spend
that last block during startup. Catalog commits use ordinary foreground
capacity; when it is exhausted, the Function mutation fails without changing
the current catalog.

When a standalone Redis replica requests a full `PSYNC`, Lavik temporarily
uses these same data devices for commands written while the RDB is sent. The
export may consume up to `redis-export-disk-backlog-size` of disk blocks; each device keeps
its eight-block defrag reserve plus two blocks for foreground writes ahead of
export allocation. A full temporary backlog or device ends that Redis sync,
not ordinary writes. The blocks are released after catch-up or on disconnect,
and startup reclaims any left by a crash. Ordinary native replication does not
write its backlog to the data devices.

## Add devices without clearing existing data

Device addition is an offline operation. The safe sequence is:

1. Stop Lavik cleanly. Do not change or clear any existing member.
2. Provision new paths whose first 4 KiB Lavik label page is zero. Include
   every existing member and every new path in the next launch.
3. Start Lavik and wait for `expanded storage set from OLD to NEW devices`
   followed by normal recovery completion before sending traffic.
4. Keep using the complete expanded path list on every later restart.

For a new regular file, allocate its final size before startup:

```sh
fallocate -l 1T /var/lib/lavik/data-1

lavik \
  --data-file /var/lib/lavik/data-0 \
  --data-file /var/lib/lavik/data-1
```

For a raw block device, first verify the exact device and that it is neither
mounted nor in use. Prefer a genuinely empty or fully sanitized device. A
device that has never held Lavik data already has a zero label. If a label
upgrade was interrupted, reopen the original set to finish it before clearing
the label. Clearing the 4 KiB label of a cleanly stopped former member makes
it eligible as a new member,
but does not provide secure erasure or a crash-safe stale-media sanitization
guarantee:

```sh
lsblk -o NAME,PATH,SIZE,MODEL,SERIAL,MOUNTPOINTS /dev/nvme1n1
findmnt -rn -S /dev/nvme1n1
sudo fuser -v /dev/nvme1n1
sudo blkdiscard -z -f --offset 0 --length 4096 /dev/nvme1n1

lavik \
  --data-file /dev/nvme0n1 \
  --data-file /dev/nvme1n1
```

The label reset is destructive to the selected new member's old Lavik
storage set. It must never target an existing member being preserved. Lavik
rewrites the new path's fixed metadata prefix, but it does not securely erase
the data region or prove every crash window between block activation and first
flush. Use fully sanitized media when stale-data isolation is required, and
retain the original data set or backup until expansion succeeds.

Expansion preserves old device IDs and assigns new IDs after them. Command-line
order is irrelevant, foreign initialized devices are rejected, and an empty
path cannot replace a missing old member. If startup is interrupted during
expansion, restart with the same complete path list; the transition is safe to
retry.

## Persistent identity and block IDs

The first 4 KiB page contains a checksummed device label: storage-set ID,
persistent device ID, device count, capacity, and block size. Device IDs are
dense in `[0, device_count)`.

A 64-bit block ID is encoded as:

```text
63                         27 26                         0
+----------------------------+----------------------------+
|       device_id (37)       |    local_block_id (27)     |
+----------------------------+----------------------------+
```

Changing `--data-file` argument order does not change identity. Startup requires
the complete persisted set and rejects a missing, duplicate, or foreign device.
While Lavik is stopped, empty devices may be appended to the complete
existing set by adding more `--data-file` arguments. Existing data and device
IDs are preserved; new device IDs are appended independently of argument order.

For the on-disk offsets of the epoch pages, system-state root, both bitmaps,
archive state and temporary label backup, see the
[device metadata layout](../architecture/04-storage-and-recovery.md#device-metadata-layout).

Opening a supported version 1 storage set upgrades its device labels to
version 2 after read-only preflight. Restart with the same member set if the
upgrade is interrupted. Startup recovers a torn label from the copy in
metadata padding. Existing blocks remain readable in place.
Older binaries reject the upgraded labels. To retain a downgrade path,
keep a pre-upgrade backup. Obsolete pre-deployment layouts that reused the
version 1 number still require reset/restore or full sync.

## Per-device allocator ownership

Each device has one allocator owner chosen from the current workers:

```text
allocator_owner = device_id % worker_count
```

The owner exclusively maintains the device's ready/cold vectors, pristine
cursor, allocation epoch, bitmap, epoch-page image, and metadata generations.
These allocator structures are ordinary owner-local state. A non-owner
requests an ID or epoch-page update through a cross-worker task; there is no
shared MPMC free queue or bitmap CAS. Separately, worker zero is the unique
writer for the process-global system-state manifest so catalog and promotion
updates cannot overwrite one another.

Fresh block IDs are activated in batches of 256. The owner makes their bitmap
bits durable before adding them to its ready pool. Reclaimed blocks follow a
cold-reuse lifecycle: clear and persist the allocation bit before adding the
ID to `cold_free`; before reuse, zero and synchronize the stale 8 KiB header,
then set and persist the allocation bit before publishing the ID as ready.

## Worker write affinity

Each worker has one ordinary append stream by default. Set
`--flush-pipeline` to a positive count to let ordinary records from different
partitions flush concurrently, with or without object storage. Each worker
creates at most one pipeline per partition it owns. A partition stays on one
stream so its writes keep their order. Transaction and indirect-key flushes
still run in queue order across the worker's streams.

All streams share the worker's write-buffer pool. The default is five buffers
per worker for any pipeline count, and the minimum is two. Each ordinary
stream can reserve one standby disk block without taking a write buffer.

For workloads that overlap ordinary rollover with transaction, indirect-key,
and extent writes, a starting point is `2 × ordinary pipelines + 3` buffers.
This allows an old block to flush while its successor accepts writes on every
ordinary pipeline, plus one concurrent write from each of the other three
paths. These counts describe simultaneous use of a shared pool. Actual demand
depends on the workload and how long flushes hold buffers. Lavik logs one
startup warning when the shared pool is smaller than this estimate for the
worker with the most ordinary pipelines, and continues with the configured size.

For example, set `--flush-pipeline=3`, `--storage-write-buffers-per-worker=9`,
and `--registered-buffer-mb-per-worker=96` for three ordinary pipelines. Nine
8 MiB buffers use 72 MiB per worker and leave 24 MiB for reads.

- Every device protects its last eight allocatable blocks for defrag. Device
  weight is its remaining foreground data-block count after that reserve.
- With at least as many workers as usable devices, every device gets one home
  worker and remaining workers are apportioned by weight.
- With more usable devices than workers, devices are greedily grouped to keep
  aggregate group weights balanced. A worker chooses within its group by the
  lowest allocated-blocks/weight ratio.
- On io_uring, allocation falls back to other devices when the preferred device
  is full. SPDK allocation stays within the worker's home devices.

SPDK groups namespaces by physical controller. Home assignments follow the
foreground capacity weights, bounded by each controller's available qpair
count. Qpair access is broader than write affinity: after covering home
workers, each controller assigns spare qpairs to other workers, preferring
those with fewer qpairs, up to one per worker. For six controllers with 16
available qpairs each and 16 workers, every worker opens all six controllers
(96 qpairs total), while retaining its weighted home write placement. Multiple
namespaces on one controller share a worker's qpair. Startup logs show
`home-workers` and `qpair-workers` separately. If a controller has fewer qpairs
than workers, connection-worker GET falls back when its worker lacks access.

Each ordinary stream requests a standby disk block when it installs an active
block. Rollover and prefetch use the same lane allocation gate. If rollover
catches an in-flight prefetch, it waits and then uses the published successor.
A foreground allocation that runs out of disk space can take an unused standby
from another lane on the worker. Shutdown returns unused reservations.

If no standby is available, rollover allocates inline from the chosen device's
ready pool. When that pool falls within 32 blocks of the defrag reserve, the
device owner starts a background 256-block refill. This normally keeps bitmap
persistence out of the inline allocation path. Weighting is computed at
startup and allocation counters are worker-local; the hot path does not read a
shared global free-space counter.

Defrag scheduling is also per device. A device has its own ready queue and a
runtime-configurable active-job limit, capped at eight to match its eight-block
reserve. `DEFRAG MAX-ACTIVE N` therefore applies independently to every device,
not across the whole process. A source block is queued on the device that
contains it, so a busy or full device does not consume another device's
permits. The reserve is capacity, not eight fixed block identities: defrag
consumes a ready destination, returns the cleaned source, and the protected
free space rotates over time.

## Recovery and worker-count changes

DB epochs and all 16,384 partition epochs are mirrored on every device. Recovery
loads them before it considers data records. The scan bitmap skips pristine
blocks, while set bits lead to a header check and, for valid headers, a full
block read.

Physical scan work is redistributed across the current workers. Recovered
blocks keep their old writer provenance only for validation and are assigned a
current runtime owner when necessary. New writes use the current worker/device
affinity. No data rewrite is required when worker count changes.

Device addition is an offline operation: stop Lavik, provision zero-label
devices, and restart with the complete old set plus the new paths. Lavik
initializes each new device's fixed metadata, mirrors the current epochs and
highest system-state root common to the old members, then publishes the larger
member count. Normal recovery accepts only the highest valid system-state
generation whose exact root is present on every configured device. A torn root
update therefore falls back to the prior common generation; a set with no
common valid generation fails startup. Interrupted expansion is safe to retry
with the same complete path list. Removing a device and adding devices while
the server is running are not implemented.

## Temporary space for Stream conversion

Stream RDB import uses unlinked files in the C library temporary directory
(normally `/tmp`) to reorder logical records and join PEL owner associations.
Export reorders consumer/PEL associations, and grouped DUMP spools its encoded
reply to determine the bulk length. These files are separate from Lavik data
files and RDB destination files. Provision temporary space for the converted
Stream plus intermediate merge runs; concurrent conversions add their space
requirements. Import sorting can temporarily retain both source runs and the
merged run, and RDB listpack expansion can exceed compressed source size.

A full temporary filesystem fails the conversion before publishing an imported
key; it does not indicate that the Lavik storage device is full. Inspect `/tmp`
capacity and process-open unlinked files when diagnosing conversion failures.
Scratch files close automatically on success, failure or process exit. The
synchronous reorder work can delay the executing worker, so schedule large RDB
imports or DUMP operations with that latency cost in mind.

## Object storage

See [Object storage](object-storage.md) to archive this storage set to S3 or
Azure Blob, recover it on replacement disks, or convert to a new device layout.
