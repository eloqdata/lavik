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

On first startup Lavik uploads the existing committed blocks and metadata
before publishing `CURRENT` and serving requests. In the bucket or container,
`CURRENT` holds a UUID, `generation/<uuid>` describes the disk layout, and
`blocks/<uuid>/` holds the archived data and metadata. Lavik maintains these
keys, including deletion when a local block is retired. Each start also writes a
small object under `probe/` and deletes it again. If one stays behind after a
failed start, you can delete it. If your access rules name single prefixes, allow
`probe/` as well; otherwise Lavik starts, but works as with a service that does
not support `If-Match`, see below. This archive tracks the database as it
changes; it provides no point-in-time history.

## When the service fails

A running server repeats requests that the service refuses for the moment (HTTP
429, 500, 502, 503, 504) or that break on the network, for up to two minutes.
Storage flushes wait during that time. Small writes still get their reply until
the write buffers are full. Commands that need the upload itself wait, for
example writes of large values, `FUNCTION LOAD` and `FLUSHDB`, and so do other
commands on a key whose write waits. After any other error, such as HTTP 403 for
expired credentials, the server refuses commands until it is restarted. The same
happens at once if a deletion gets no clear answer (a broken connection, a
timeout, or HTTP 500, 502 or 504), because it could still take effect later. The
overwrite of a metadata page is safe to repeat if the service supports
`If-Match` for PUT, as S3 and Azure Blob do. The server checks this at startup.
Without it, an overwrite without a clear answer stops the server like a deletion
does, and the log says so at startup. Block data has no such check: the server
relies on the service not to apply a request that broke off after the repeated
one succeeded, the block was removed and a new block took its place. On a small
or almost full disk this can happen within seconds. The log line `object
storage: … failed` names the request and the cause.

## Restart on the same disks

Use the original start command. After a crash, Lavik uses its remote write
markers to reconcile affected slots with the local disks before serving.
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
and the new weights; existing local block positions are preserved. Running it
on the published devices with the current weights resumes any unfinished
generation cleanup.

For local device sizing see [Multi-device storage](multi-device-storage.md).
For the archive format and recovery invariants see
[Record and transaction block flush objects](../architecture/16-record-block-objects.md).
