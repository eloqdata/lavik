# Local object storage round trip

This test runs one Bycorf worker against RustFS (S3) and Azurite (Azure Blob).
The driver starts a disposable Docker container on a random loopback port
and creates the bucket or container. It passes fresh credentials over stdin to
the C++ [S3 client](../../include/lavik/object_store/s3_client.h) or
[Azure Blob client](../../include/lavik/object_store/azure_blob_client.h).
Each client signs its own requests over Lavik's
[HTTP client](../../include/lavik/net/http_client.h).

Both services exercise binary PUT/GET, ETag replacement and stale ETag
rejection, bounded downloads, deletion and missing keys. The probe lists
across a page boundary using a UTF-8 prefix with reserved characters, checks
that a key outside the prefix is excluded, and verifies that each service
rejects a request signed with the wrong key. The Azure probe uses host-style
and path-style requests against the same container.

Use a Linux host with io_uring, Docker access, the Lavik build prerequisites,
and Python 3.10 or newer.
From the repository root, with submodules initialized:

```sh
cmake -S . -B build -DBUILD_TESTING=ON
cmake --build build --target lavik_http_client_test lavik_s3_protocol_test lavik_azure_blob_protocol_test lavik_object_store_probe
ctest --test-dir build --output-on-failure -R '^lavik_(http_client|s3|azure_blob)_protocol$'
python3 -m venv /tmp/lavik-object-store-venv
/tmp/lavik-object-store-venv/bin/pip install boto3==1.44.7 azure-storage-blob==12.19.1
/tmp/lavik-object-store-venv/bin/python tests/object_store/roundtrip.py build/lavik_object_store_probe
```

The HTTP protocol test runs its delayed HTTPS peer on the same worker as the
client. The provider protocol tests check fixed signatures against their SDKs and
exercise malformed listings, key decoding and opaque markers. All protocol
tests run offline.

Pass `--provider s3` or `--provider azure` to run one service. Each run
generates its own credentials and removes its containers on exit.

## Restore a flushed block

The record-block probe runs three real flushes of the same allocation. It
registers three generations and forces one-entry pages while listing metadata
and collecting old and unfinished generations. It downloads the surviving
block, copies its verified inline flush objects into a new generation, and
checks rejection of a corrupt source header and a missing middle fragment. It installs the new image on the disk and slot selected by a
three-device layout with weights 3, 1 and 1, then cold-starts that set, reloads
its published layout and reads all three records.

The raw-block driver allocates a source loop device and three disposable
targets per provider, using files for S3 and loop devices for Azure. Run it on a host with Docker, loop device support, and
root access for `losetup` and
`mknod` (via noninteractive sudo when running as a regular user). The
temporary directory must allow private device nodes.

```sh
cmake --build build --target lavik_record_block_objects_test lavik_record_block_probe
ctest --test-dir build -R '^lavik_record_block_objects$' --output-on-failure
/tmp/lavik-object-store-venv/bin/python tests/object_store/roundtrip.py --raw-blocks build/lavik_record_block_probe
```

The offline protocol test simulates a lost PUT acknowledgement and checks
retry bytes, allocation identity, and terminal failure.

## Cross-worker transaction recovery

The transaction probe sets a key on each of two workers to `0`, then updates
both to `1` in one storage transaction. Each worker publishes its ordinary
and transaction streams under separate remote IDs. With both participant
uploads acknowledged and the decision uploaded, cold recovery reads `1,1`.
A failure at the second participant or immediately before the decision PUT
leaves `0,0`. Losing the final acknowledgement after the service accepted
the decision fails the local publisher and recovers `1,1`. Each case uses a
new pair of raw devices.

```sh
cmake --build build --target lavik_transaction_block_probe
/tmp/lavik-object-store-venv/bin/python tests/object_store/roundtrip.py --tx-blocks build/lavik_transaction_block_probe
```

## Database archive and layout conversion

The server probe uses real Redis commands, RustFS, Azurite and disposable storage paths.
It exercises local restore and layout conversion between regular files and
loop devices with 512-byte and 4 KiB logical sectors. It observes a local
dirty bit on a live stream, removes its last fragment, and checks that restart
repairs the slot while skipping an unrelated key. The probe restores a one-device database onto three unequal disks, and verifies
its transaction, indirect key, retired extent, DB epoch and Function catalog
through the running server. It changes the weights of the restored set, appends a new value and recovers the three disks onto one fresh device.
With a Debug or fault-enabled binary, enable conversion crash points to
exercise a fresh restore after partial installation and before publication,
and completion of the local state marker after publication. The probe also
checks clean restart and block repair after a killed writer. During reweighting
it crashes on each side of the `CURRENT` switch and verifies the local binding
and reuse of the published generation.

The offline `lavik_archive_retry_e2e` test runs a local S3 simulator. It
delays conditional writes and retired fragments, interrupts retirement,
checks checkpoint reuse and exercises v1 recovery and conversion to v2.
The upgrade leaves old generations intact until offline collection. A failed
deletion is retried offline after a restart on the published generation.
It simulates a torn first block header and checks that reconciliation
preserves live allocations and stops on listing or tombstone read failures.
A delayed `CURRENT` switch must fail after a restart or candidate cleanup.
The simulator drops replies during both creation and replacement of `CURRENT`
and checks that restart reuses the published generation. A delayed publication
is tested both before and after restart chooses its generation. It also interrupts
the first dirty bitmap update and verifies that a corrupt pair permits a
record scan on legacy disks and stops archived startup on v3 disks.
The test restores onto a blank disk to verify that post-restart writes
reached the generation still named by `CURRENT`.

```sh
cmake --build build --target lavik
LAVIK_TEST_FAULTS_AVAILABLE=1 /tmp/lavik-object-store-venv/bin/python tests/object_store/roundtrip.py --restore build/lavik
```
