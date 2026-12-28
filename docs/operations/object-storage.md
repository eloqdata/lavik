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

# Object storage

[简体中文](object-storage.zh-CN.md)

Object storage archiving and restore require Lavik v0.4.0 or later.

Lavik serves reads from local storage. With object storage enabled, each
storage flush also waits for its archive upload. Use an archive to recover
the published data if the local disks are lost. Redis write replies still
follow their normal acknowledgement policy; a reply can precede a flush.

## Start archiving

Create an empty S3 bucket or Azure Blob container dedicated to **one Lavik
storage set**, with a single active writer. Grant the server list, read,
write and delete access. Leave lifecycle expiration off for the archive keys:
a block can remain live even if it has not been updated for months.

Use the io_uring storage backend. Each `--data-file` can be an existing
Lavik file, a pre-sized new file or a raw block device. For the example below,
prepare a new file once, or substitute your existing data path.

```sh
fallocate -l 1G lavik.data
```

Choose one provider. The following Bash examples keep its options in an array
so the same settings can be reused during restore.

**S3 or RustFS.** Provide `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` in
the Lavik process environment. For temporary credentials also provide
`AWS_SESSION_TOKEN`. Lavik reads these variables directly. An instance role
or an AWS CLI profile alone does not supply them. Set the signing region to
the bucket's region. For RustFS substitute its S3 API endpoint (for example
`http://127.0.0.1:9900`) and the region configured on the service.

```bash
archive=(--object-store=s3 --object-endpoint=https://s3.us-east-1.amazonaws.com
         --object-region=us-east-1 --object-container=my-lavik-bucket)
lavik "${archive[@]}" --data-file=lavik.data
```

**Azure Blob.** Provide `AZURE_STORAGE_ACCOUNT` and `AZURE_STORAGE_KEY` in the
Lavik process environment. The key is the storage account's Shared Key.
For Azurite use its Blob endpoint and add `--object-azure-path-style`.
For either provider, HTTPS uses the system CA bundle; set
`--object-ca-file=/path/to/ca.pem` for a private CA. The endpoint is the
service origin; supply the bucket or container name separately.

```bash
archive=(--object-store=azure
         --object-endpoint="https://${AZURE_STORAGE_ACCOUNT}.blob.core.windows.net"
         --object-container=my-lavik-container)
lavik "${archive[@]}" --data-file=lavik.data
```

On first startup Lavik uploads the existing committed blocks and metadata,
syncs the generation UUID to the local disks and publishes `CURRENT` before
serving requests. In the bucket or container,
`CURRENT` holds the generation UUID on its first line and a writer UUID on
the second. Legacy objects contain only the generation UUID.
`generation/<uuid>` describes the disk layout, and
`blocks/<uuid>/` holds the archived data and metadata. Lavik maintains these
keys. Each start also writes a temporary object under `probe/` and attempts
to delete it. Allow access to this prefix. The server refuses to start if it
cannot verify conditional PUT with `If-Match`. You can remove leftover probe
objects. The archive tracks the current database and has no point-in-time history.

The first archived start upgrades device labels to version 3 without moving
data. Before the upgrade, Lavik initializes the shared bitmap. If a legacy
checkpoint bitmap is corrupt, Lavik logs a warning and scans records instead.
After the upgrade, corruption of both copies can prevent archived startup
because they may track pending uploads or retirements.
Older binaries cannot open these disks. Back up the disks first if you
need to downgrade. A legacy v1 archive is readable. Attaching it for writes
uploads the complete local baseline to a new v2 generation and switches
`CURRENT`. If the PUT reply is lost, Lavik can confirm the switch by reading
back both UUIDs and the new ETag. After a crash, the original disks can
resume the new generation if `CURRENT` already names it. If the switch has
not taken effect, startup can repeat the full upload.
Server startup leaves old generations in place. Budget for their
storage until [offline cleanup](#clean-up-old-generations).
Each new generation also creates one 4 KiB tombstone object per
507 physical slots and one epoch watermark per device. During use, a device
reserves up to 262,144 allocation epochs per conditional watermark update.
The server caches tombstone pages on demand.

## When the service fails

A running server repeats requests that the service refuses for the moment (HTTP
429, 500, 502, 503, 504) or that break on the network, for up to two minutes.
Storage flushes wait during that time. Small writes still get their reply until
the write buffers are full. Commands that need the upload itself wait, for
example writes of large values, `FUNCTION LOAD` and `FLUSHDB`, and so do other
commands on a key whose write waits. A terminal upload or retirement failure
stops writes until restart. Check the log for the failing request and cause.
Retirement records the old allocation epoch before the slot becomes reusable.
Delayed uploads and deletions address only that old epoch. Failed cleanup
can leave obsolete objects until generation collection. Do not delete
archive objects manually.

## Restart on the same disks

Use the original start command. Resuming the same generation takes one
conditional PUT to `CURRENT` before any repair or new writes. It changes
the writer UUID to invalidate delayed generation switches. If this step
fails, keep other writers stopped and retry startup. Collection performs
the same check before deleting obsolete generations.

After a crash, Lavik reads a local dirty bitmap and repairs affected slots
before serving. An ordinary restart does not enumerate all archived blocks.
If you opened the disks with archiving disabled, enabling it again uploads a
full baseline. If the bucket belongs to a different storage set, normal
startup fails. Use the explicit restore procedure to adopt its data.
Replacing local data via `--load-rdb-replace` requires a fresh archive
without a published `CURRENT`.

## Recover from the archive

Stop the old server and any other process using the archive. Both restore
commands overwrite their target disks, read from `CURRENT`, and exit before
serving clients. Choose **one**. Keep the same provider settings and
credentials; on a new host, define the Bash array again.

| Target disks | Command | Effect on the archive |
|---|---|---|
| Same device count and capacities in 8 MiB blocks | `--object-restore-local` | Reads the published generation and keeps `CURRENT` unchanged |
| Different count, capacities, or placement weights | `--object-restore-and-publish` | Rebuilds the target, uploads a new generation, then switches `CURRENT` |

If the original disks survive, restart there first to upload pending data.
With only remote objects, recovery can lose a final locally committed flush
that never reached the service. A local restore leaves the archive intact.
The first archived server start on the restored disks uploads a new baseline
and switches generations to isolate delayed requests from the previous host.

For a same-layout restore of the single 1 GiB file above, provision a blank
replacement at the same size. Existing device labels establish identity even
if paths are reordered. On blank disks Lavik matches capacity, then assigns
remaining equal-capacity devices in argument order.

```bash
fallocate -l 1G recovered.data
lavik "${archive[@]}" --object-restore-local --data-file=recovered.data &&
  lavik "${archive[@]}" --data-file=recovered.data
```

For a different layout, provision fresh targets with enough combined usable
slots to hold all live blocks. Files and raw devices can be mixed, including
across 512-byte and 4 KiB logical sectors. This example uses three prepared
devices with placement weights 3:1:1. Weights default to equal. Normal starts
load the published weights.

```bash
disks=(--data-file=/dev/nvme1n1 --data-file=/dev/nvme2n1 --data-file=/dev/nvme3n1)
lavik "${archive[@]}" "${disks[@]}" --object-restore-and-publish \
  --object-device-weights=0=3,1=1,2=1 &&
  lavik "${archive[@]}" "${disks[@]}"
```

Wait for exit status 0 before starting the server. If interrupted, keep the
old server stopped and repeat the same restore command on the same targets.
Conversion collects obsolete generations after publication. To change only the
weights on the original disks, use the conversion command with those disks
and the new weights. Existing local block positions are preserved.

## Clean up old generations

Stop all processes using the archive. Run `--object-restore-and-publish`
with the **current storage set** and omit `--object-device-weights`. With
matching disk identities and capacities, this collects obsolete and abandoned
generations without uploading a new baseline. Using replacement disks can
trigger a restore instead. If cleanup fails, retry on the same disks.

For local device sizing see [Multi-device storage](multi-device-storage.md).
For the archive format and recovery invariants see
[Record and transaction block flush objects](../architecture/16-record-block-objects.md).
