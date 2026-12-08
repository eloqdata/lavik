# Copyright (C) 2026 EloqData Inc.
# SPDX-License-Identifier: Apache-2.0
"""Exercise archive publication using the real server and disposable storage paths."""

import binascii
import os
import struct
import subprocess
import sys
import tempfile
from contextlib import contextmanager
from pathlib import Path

from loop_device import loop_device

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from defrag_payload_e2e import Client, free_ports
from tx_commit_retry_e2e import command, drain, wait_for


@contextmanager
def server(binary, arguments, devices, env, directory, *, crash=False):
    port, metrics = free_ports()
    log_path = Path(directory) / "server.log"
    with log_path.open("ab") as log:
        proc = subprocess.Popen(
            [
                binary,
                *arguments,
                f"--port={port}",
                f"--metrics-port={metrics}",
                "--threads=2",
                "--no-pin-workers",
                "--max-memory=2G",
                "--logtostderr",
                "--record-crc",
                "--defrag-paused",
                *[f"--data-file={p}" for p in devices],
            ],
            cwd=directory,
            stdout=log,
            stderr=subprocess.STDOUT,
            env=env,
        )
        client = None
        try:

            def connected():
                nonlocal client
                if proc.poll() is not None:
                    raise AssertionError(log_path.read_text()[-4000:])
                try:
                    client = Client(port)
                    return command(client, "PING") == b"PONG"
                except OSError:
                    return False

            wait_for(connected, "server did not start", timeout=90)
            yield client
        finally:
            if client:
                client.socket.close()
            if crash:
                proc.kill()
            else:
                proc.terminate()
            try:
                proc.wait(timeout=60)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise
            if proc.returncode not in ((-9,) if crash else (0,)):
                raise AssertionError(log_path.read_text()[-4000:])


def check_parallel_flush(binary, args, target, env, directory, list_keys, get):
    # Exercise a lane beyond an eight-bit mask while lane zero is paused.
    pipelines = 9
    tags = [
        next(
            str(i).encode()
            for i in range(100)
            if (binascii.crc_hqx(str(i).encode(), 0) % 16384) % (2 * pipelines)
            == lane * 2
        )
        for lane in (0, 1, pipelines - 1)
    ]
    first, other, third = [b"{" + tag + b"}lane-test" for tag in tags]
    hold = Path(directory) / "hold-first-lane"
    prefetch = Path(directory) / "hold-first-lane-standby"
    log = Path(directory) / "server.log"
    start = log.stat().st_size
    prefix = f"blocks/{get('CURRENT').decode()}/0/"
    before = set(list_keys(prefix))
    hold.touch()
    prefetch.touch()
    with server(
        binary,
        [*args, f"--flush-pipeline={pipelines}"],
        target,
        env
        | {
            "LAVIK_FLUSH_SNAPSHOT_PAUSE_FILE": str(hold),
            "LAVIK_STANDBY_PREFETCH_PAUSE_FILE": str(prefetch),
        },
        directory,
    ) as client:
        try:
            assert command(client, "SET", first, "held-prefix") == b"OK"
            wait_for(
                lambda: b"fault pause reached: LAVIK_FLUSH_SNAPSHOT_PAUSE_FILE"
                in log.read_bytes()[start:],
                "first lane did not enter its flush",
            )
            # Lane zero's prefetch owns its allocation gate. Both peers must
            # allocate their first block while that gate is still held.
            wait_for(
                lambda: b"fault pause reached: LAVIK_STANDBY_PREFETCH_PAUSE_FILE"
                in log.read_bytes()[start:],
                "standby prefetch did not take the first lane's allocation gate",
            )
            # Fail before the fault hook times out and releases the gate.
            timeout = client.socket.gettimeout()
            client.socket.settimeout(5)
            for peer in (other, third):
                assert command(client, "SET", peer, "allocated") == b"OK"
            client.socket.settimeout(timeout)
            prefetch.unlink()
            # Queue a successor on the held lane before requesting the other
            # lane. It must remain behind the first block even after rollover.
            writes = [[b"SET", first, b"x" * 4096]] * 256
            for _ in range(9):
                assert client.batch(writes) == [b"OK"] * len(writes)
            assert command(client, "SET", first, "held-successor") == b"OK"
            assert command(client, "SET", other, "independent-lane") == b"OK"

            assert command(client, "SET", third, "third-lane") == b"OK"

            def independent_published():
                fragments = [get(k) for k in set(list_keys(prefix)) - before]
                assert all(b"held-successor" not in v for v in fragments)
                assert all(b"held-prefix" not in v for v in fragments)
                return all(
                    any(marker in v for v in fragments)
                    for marker in (b"independent-lane", b"third-lane")
                )

            wait_for(independent_published, "other lane did not publish")
        finally:
            prefetch.unlink(missing_ok=True)
            hold.unlink(missing_ok=True)
        drain(client)
    # Lane ownership is transient. Read the data with the default lane count.
    with server(binary, args, target, env, directory) as client:
        assert command(client, "MGET", first, other, third) == [
            b"held-successor",
            b"independent-lane",
            b"third-lane",
        ]

    # Crash with the first snapshot still held before local I/O. A published
    # independent key must recover even when the earlier write did not land.
    before = set(list_keys(prefix))
    start = log.stat().st_size
    hold.touch()
    try:
        with server(
            binary,
            [*args, f"--flush-pipeline={pipelines}"],
            target,
            env | {"LAVIK_FLUSH_SNAPSHOT_PAUSE_FILE": str(hold)},
            directory,
            crash=True,
        ) as client:
            assert command(client, "SET", first, "not-on-disk") == b"OK"
            wait_for(
                lambda: b"fault pause reached: LAVIK_FLUSH_SNAPSHOT_PAUSE_FILE"
                in log.read_bytes()[start:],
                "first lane did not pause before the crash",
            )
            assert command(client, "SET", other, "surviving-lane") == b"OK"
            wait_for(
                lambda: any(
                    b"surviving-lane" in get(k) for k in set(list_keys(prefix)) - before
                ),
                "other lane did not publish before the crash",
            )
    finally:
        hold.unlink(missing_ok=True)
    with server(binary, args, target, env, directory) as client:
        assert command(client, "MGET", first, other, third) == [
            b"held-successor",
            b"surviving-lane",
            b"third-lane",
        ]


def check_delete_progress(binary, args, target, env, directory, list_keys, get):
    marker = Path(directory) / "hold-marker-delete"
    retire = Path(directory) / "hold-retire-delete"
    holds = {
        "LAVIK_HOLD_ARCHIVE_MARKER_DELETE": str(marker),
        "LAVIK_HOLD_ARCHIVE_RETIRE_DELETE": str(retire),
    }
    prefix = f"blocks/{get('CURRENT').decode()}/"

    def reached(variable):
        wait_for(
            lambda: f"fault pause reached: {variable}"
            in (Path(directory) / "server.log").read_text(),
            f"archive deletion did not reach {variable}",
            timeout=15,
        )

    with server(binary, args, target, env | holds, directory) as client:
        # This value spans two extents. Both must reach the archive
        # before HSET returns. Keep its WAL DELETEs outstanding.
        existing = set(list_keys(prefix + "0/"))
        marker.touch()
        retire.touch()
        try:
            value = b"pending-delete-probe" * (500 * 1024)
            assert command(client, "HSET", "{delete}extent", "f", value) == b"1"
            reached("LAVIK_HOLD_ARCHIVE_MARKER_DELETE")
            old_extents = {
                k
                for k in set(list_keys(prefix + "0/")) - existing
                if k.endswith("/8192") and b"pending-delete-probe" in get(k)
            }
            assert len(old_extents) == 2, old_extents
            old_slots = {k.removeprefix(prefix).rsplit("/", 1)[0] for k in old_extents}

            def marked_slots():
                return {
                    k.split("/wal/")[1].split("/", 1)[1]
                    for k in list_keys(prefix + "wal/")
                }

            assert old_slots <= marked_slots()
            # Fill and seal more ordinary blocks on this worker than
            # it has write buffers while marker deletion is paused.
            for i in range(6):
                writes = [[b"SET", b"{delete}inline", bytes([i]) * 4096]] * 256
                for _ in range(8):
                    assert client.batch(writes) == [b"OK"] * len(writes)
                drain(client)
            assert command(client, "HSET", "{delete}extent", "f", "retired") == b"0"
            drain(client)
            marker.unlink()
            reached("LAVIK_HOLD_ARCHIVE_RETIRE_DELETE")
            # The retirement owns the old slots but has released the
            # device lock. A fresh extent can allocate from this disk.
            other = b"independent-allocation" * (450 * 1024)
            assert command(client, "HSET", "{delete}other", "f", other) == b"1"
            assert old_slots <= marked_slots()
            assert all(b"pending-delete-probe" in get(k) for k in old_extents)
            assert command(client, "HGET", "{delete}other", "f") == other
        finally:
            marker.unlink(missing_ok=True)
            retire.unlink(missing_ok=True)
        wait_for(
            lambda: not old_extents.intersection(list_keys(prefix + "0/")),
            "retired fragments did not drain",
        )
    assert not list_keys(prefix + "wal/")


def exercise(
    binary,
    provider,
    port,
    container,
    account,
    secret,
    devices,
    list_keys,
    remove,
    get,
    put,
    restore=False,
):
    args = [
        f"--object-store={provider}",
        f"--object-endpoint=http://127.0.0.1:{port}",
        f"--object-container={container}",
    ]
    env = os.environ.copy()
    if provider == "azure":
        args.append("--object-azure-path-style")
        env.update(AZURE_STORAGE_ACCOUNT=account, AZURE_STORAGE_KEY=secret)
    else:
        env.update(AWS_ACCESS_KEY_ID=account, AWS_SECRET_ACCESS_KEY=secret)
    long_key = b"K" * (9 * 1024 * 1024)
    library = b"#!lua name=archived\nredis.register_function('answer', function() return 42 end)"

    large_value = bytes(range(256)) * (9 * 1024 * 1024 // 256)

    def verify(client):
        assert command(client, "GET", "sector-sized") == bytes(range(256)) * 2
        assert command(client, "MGET", "x", "y") == [b"one", b"two"]
        assert command(client, "GET", long_key) == b"external key"
        assert command(client, "GET", "large") == large_value
        assert command(client, "FCALL", "answer", 0) == b"42"
        assert command(client, "SELECT", 1) == b"OK"
        assert command(client, "GET", "obsolete") is None
        assert command(client, "SELECT", 0) == b"OK"

    with tempfile.TemporaryDirectory() as directory:
        # Empty RDB with its optional checksum disabled. Replacement is allowed
        # on initial publication and must be rejected once CURRENT exists.
        rdb = Path(directory) / "empty.rdb"
        rdb.write_bytes(b"REDIS0010\xff" + bytes(8))
        replace = [*args, f"--load-rdb={rdb}", "--load-rdb-replace"]
        # Exercise cross-layout restore from an archive produced by three lanes.
        source = (
            [
                *replace,
                "--flush-pipeline=3",
                "--storage-write-buffers-per-worker=2",
            ]
            if restore
            else replace
        )
        with server(binary, source, devices[:1], env, directory) as client:
            # A single small record in a fresh store leaves its slot active.
            # After the churn workload a flushed slot can already be sealed.
            prefix = f"blocks/{get('CURRENT').decode()}/"
            assert command(client, "SET", "marker-probe", "first-flush") == b"OK"

            def first_flush_is_marked():
                for mark in list_keys(prefix + "wal/"):
                    device, slot = mark.rsplit("/", 2)[-2:]
                    for fragment in list_keys(f"{prefix}{device}/{slot}/"):
                        if b"first-flush" in get(fragment):
                            assert get(mark) == b""
                            return True
                return False

            wait_for(first_flush_is_marked, "active flush has no slot marker")
            assert command(client, "SELECT", 1) == b"OK"
            assert command(client, "SET", "obsolete", "value") == b"OK"
            assert command(client, "FLUSHDB") == b"OK"
            assert command(client, "SELECT", 0) == b"OK"
            assert (
                command(client, "SET", "sector-sized", bytes(range(256)) * 2) == b"OK"
            )
            assert command(client, "MSET", "x", "one", "y", "two") == b"OK"
            assert command(client, "SET", long_key, b"external key") == b"OK"
            assert command(client, "SET", "large", large_value) == b"OK"
            assert command(client, "FUNCTION", "LOAD", library) == b"archived"
        current = get("CURRENT").decode()
        with devices[0].open("rb", buffering=0) as disk:
            label = disk.read(4096)
            rejected = subprocess.run(
                [
                    binary,
                    *replace,
                    f"--data-file={devices[0]}",
                    "--threads=2",
                    "--no-pin-workers",
                    "--max-memory=2G",
                    "--logtostderr",
                ],
                cwd=directory,
                env=env,
                capture_output=True,
                timeout=40,
            )
            assert rejected.returncode == 1 and (
                b"replacing a local storage set requires a fresh object namespace"
                in rejected.stderr
            ), rejected.stderr[-4000:]
            disk.seek(0)
            assert disk.read(4096) == label
        assert get("CURRENT").decode() == current
        prefix = f"blocks/{current}/"

        def binding_pages():
            # Both local archive slots live in the first 8 MiB on these disks.
            with devices[0].open("rb") as disk:
                metadata = disk.read(8 * 1024 * 1024)
            return {
                offset: metadata[offset : offset + 4096]
                for offset in range(0, len(metadata), 4096)
                if current.encode() in metadata[offset : offset + 128]
            }

        # A normal shutdown drains the WAL. Even with an empty WAL the next
        # start repairs fixed pages, without rotating the local binding.
        binding = binding_pages()
        assert binding and not list_keys(prefix + "wal/")
        fixed_page = min(list_keys(prefix + "meta/0/"))
        original_page = get(fixed_page)
        remove(fixed_page)
        with server(binary, args, devices[:1], env, directory):
            assert get(fixed_page) == original_page
            assert binding_pages() == binding
        assert binding_pages() == binding
        if restore:
            # An ordinary start with an extra blank disk must fail before
            # native device discovery can expand and relabel the source set.
            def labels():
                result = []
                for path in devices[:2]:
                    with open(path, "rb", buffering=0) as raw:
                        result.append(raw.read(4096))
                return result

            original = labels()
            redis_port, metrics_port = free_ports()
            wrong = subprocess.run(
                [
                    binary,
                    *args,
                    "--threads=2",
                    "--no-pin-workers",
                    "--max-memory=2G",
                    "--logtostderr",
                    f"--port={redis_port}",
                    f"--metrics-port={metrics_port}",
                    *[f"--data-file={p}" for p in devices[:2]],
                ],
                cwd=directory,
                env=env,
                capture_output=True,
                timeout=40,
            )
            assert (
                wrong.returncode == 1
                and b"incomplete or mismatched local storage set" in wrong.stderr
            ), wrong.stderr[-4000:]
            assert labels() == original
            with server(
                binary, args, devices[:1], env, directory, crash=True
            ) as client:
                assert command(client, "DEFRAG", "PAUSE") == b"OK"
                payload = b"archive-defrag-" * 18000
                keys = [f"churn-{i}".encode() for i in range(128)]
                for i in range(0, len(keys), 8):
                    assert (
                        client.batch([[b"SET", k, payload] for k in keys[i : i + 8]])
                        == [b"OK"] * 8
                    )
                assert (
                    command(client, "SET", "replaced", b"R" * (9 * 1024 * 1024))
                    == b"OK"
                )
                drain(client)

                def fragments():
                    return {
                        k.rsplit("/", 1)[0]
                        for k in list_keys(prefix)
                        if "/meta/" not in k and "/wal/" not in k
                    }

                allocated = fragments()
                for i in range(0, len(keys), 16):
                    assert (
                        client.batch([[b"SET", k, b"new"] for k in keys[i : i + 16]])
                        == [b"OK"] * 16
                    )
                assert command(client, "SET", "replaced", "new") == b"OK"
                drain(client)
                assert command(client, "DEFRAG", "RESUME") == b"OK"
                wait_for(
                    lambda: bool(allocated - fragments()),
                    "no remote allocation was retired",
                    timeout=60,
                )

            # Model a crash after deleting the first fragment but before the
            # remaining fragments. Pick an unpublished ID on the source disk.
            def inject_tail():
                published = fragments()
                block = next(
                    f"{prefix}0/{i}"
                    for i in range(1, 64)
                    if f"{prefix}0/{i}" not in published
                )
                tail = block + "/16384"
                put(
                    prefix
                    + "wal/00000000-0000-4000-8000-000000000002/"
                    + block.removeprefix(prefix),
                    b"",
                )
                put(tail, b"interrupted retirement")
                return tail

            leftover = inject_tail()
            with server(binary, args, devices[:1], env, directory) as client:
                assert not list_keys(leftover)
                assert command(client, "GET", "replaced") == b"new"
                assert command(client, "GET", "churn-0") == b"new"
                # Keep enough live extents to reach the third target disk
                # regardless of how much churn the compactor has reclaimed.
                for i in range(5):
                    assert command(client, "SET", f"extent-{i}", large_value) == b"OK"
        before = set(list_keys(prefix))
        with server(binary, args, devices[:1], env, directory, crash=True) as client:
            verify(client)
            assert command(client, "SET", "repair", "survives") == b"OK"

            # Wait for the uploaded record before killing the server. Its slot
            # may be sealed as soon as the PUT completes.
            def repair_is_uploaded():
                return any(
                    b"survives" in get(k)
                    for k in set(list_keys(prefix)) - before
                    if "/meta/" not in k and "/wal/" not in k
                )

            wait_for(repair_is_uploaded, "repair fragment was not uploaded")
            drain(client)
        # Recreate the observable state after local fdatasync and before PUT.
        new = [
            k
            for k in set(list_keys(prefix)) - before
            if "/meta/" not in k and "/wal/" not in k
        ]
        chain = next(k.rsplit("/", 1)[0] + "/" for k in new if b"survives" in get(k))
        missing = max(list_keys(chain), key=lambda k: int(k.rsplit("/", 1)[1]))
        slot = missing.removeprefix(prefix).rsplit("/", 1)[0]
        assert len(slot.split("/")) == 2
        marker = prefix + "wal/00000000-0000-4000-8000-000000000001/" + slot
        put(marker, b"")
        # Deliberately malformed, unmarked fragment: ordinary reconciliation
        # must never enumerate the generation-wide block prefix.
        unmarked = prefix + "unmarked-canary"
        put(unmarked, b"")
        remove(missing)
        missing_page = min(list_keys(prefix + "meta/0/"))
        remove(missing_page)
        with server(binary, args, devices[:1], env, directory) as client:
            verify(client)
            assert command(client, "GET", "repair") == b"survives"
            assert missing in list_keys(prefix)
            assert not list_keys(marker)
            assert list_keys(unmarked) == [unmarked]
            remove(unmarked)
            assert missing_page in list_keys(prefix)
        assert get("CURRENT").decode() == current
        if restore:
            # A nonempty scan bitmap exists locally after this workload. Only
            # epoch and system-root pages should have reached object storage.
            # The system-root A/B pair is the final archived pair; the local
            # bitmap follows it on disk, even when one of its pages is blank.
            pages = sorted(
                list_keys(prefix + "meta/0/"),
                key=lambda key: int(key.rsplit("/", 1)[1]),
            )
            kinds = [struct.unpack_from("<H", get(key), 12)[0] for key in pages]
            assert set(kinds) <= {0, 1, 4} and 4 in kinds[-2:], kinds
            # Import and FUNCTION LOAD leave an even source generation. Its
            # first post-restore update must target the other metadata slot.
            root_generation = max(
                struct.unpack_from("<Q", get(k), 24)[0] for k in pages[-2:]
            )
            assert root_generation > 0 and root_generation % 2 == 0, root_generation
            striped = devices[1:4]

            def restore_disks(
                weights=None, crash=None, *, target=striped, local=False, error=None
            ):
                argv = [
                    binary,
                    *args,
                    "--object-restore-local"
                    if local
                    else "--object-restore-and-publish",
                    "--threads=2",
                    "--logtostderr",
                    *[f"--data-file={p}" for p in target],
                ]
                if weights:
                    argv.append(f"--object-device-weights={weights}")
                result = subprocess.run(
                    argv,
                    env=env | ({"LAVIK_CRASH_POINT": crash} if crash else {}),
                    cwd=directory,
                    capture_output=True,
                    timeout=180,
                )
                if error:
                    assert result.returncode != 0 and error in result.stderr, (
                        result.stderr[-4000:]
                    )
                    return
                assert result.returncode == (86 if crash else 0), (
                    result.stdout + result.stderr
                )[-4000:]

            # Explicit local recovery is cloud-authoritative even on the old
            # disks. A standalone write must disappear, with CURRENT and all
            # remote objects preserved throughout staging and retry.
            with server(binary, [], devices[:1], env, directory) as client:
                assert command(client, "SET", "local-only", "discard") == b"OK"
            archived = set(list_keys(""))
            conflict = subprocess.run(
                [
                    binary,
                    "--object-restore-local",
                    "--object-restore-and-publish",
                    "--threads=2",
                    "--logtostderr",
                ],
                env=env,
                cwd=directory,
                capture_output=True,
                timeout=15,
            )
            assert conflict.returncode != 0 and (
                b"exactly one of --object-restore-local and --object-restore-and-publish"
                in conflict.stderr
            ), conflict.stderr
            # Both restore modes must reject aliases before formatting any
            # target. Device 2 is a blank regular file on both providers.
            alias = Path(directory) / "target-link"
            alias.symlink_to(devices[2])
            for local in (True, False):
                restore_disks(
                    target=[devices[2], alias],
                    local=local,
                    error=b"duplicate archive target",
                )
            # Map adjacent 32 MiB slices of the same file and a third view
            # straddling their boundary. The adjacent pair passes preflight
            # and reaches the one-device archive's layout check.
            unit = 16 * 1024 * 1024

            def slice_at(name, start):
                return loop_device(
                    devices[2],
                    Path(directory) / name,
                    "--offset",
                    str(start),
                    "--sizelimit",
                    str(2 * unit),
                )

            with (
                slice_at("first", 0) as first,
                slice_at("second", 2 * unit) as second,
                slice_at("middle", unit) as middle,
            ):
                for targets in (
                    [devices[2], second],
                    [second, alias],
                    [first, middle],
                    [second, middle],
                ):
                    for local in (True, False):
                        restore_disks(
                            target=targets,
                            local=local,
                            error=b"duplicate archive target",
                        )
                restore_disks(
                    target=[second, first], local=True, error=b"published device count"
                )
            with devices[2].open("rb") as disk:
                for offset in (0, unit, 2 * unit):
                    disk.seek(offset)
                    assert disk.read(4096) == bytes(4096)
            wrong = devices[2:3]
            with wrong[0].open("rb") as disk:
                untouched = disk.read(4096)
            restore_disks(target=wrong, local=True, error=b"matching disk capacities")
            with wrong[0].open("rb") as disk:
                assert disk.read(4096) == untouched
            if os.getenv("LAVIK_TEST_FAULTS_AVAILABLE") == "1":
                restore_disks(
                    crash="object-restore-block-installed",
                    target=devices[:1],
                    local=True,
                )
                # CURRENT still matches the source. It cannot authorize serving
                # a partially restored disk in either native startup mode.
                for archive_args in (args, []):
                    refused = subprocess.run(
                        [
                            binary,
                            *archive_args,
                            f"--data-file={devices[0]}",
                            "--threads=2",
                            "--no-pin-workers",
                            "--max-memory=2G",
                            "--logtostderr",
                        ],
                        cwd=directory,
                        env=env,
                        capture_output=True,
                        timeout=40,
                    )
                    assert (
                        refused.returncode == 1 and b"incomplete" in refused.stderr
                    ), refused.stderr[-4000:]
                restore_disks(target=devices[:1], error=b"incomplete local restore")
            restore_disks(target=devices[:1], local=True)
            assert get("CURRENT").decode() == current and set(list_keys("")) == archived
            with server(binary, args, devices[:1], env, directory) as client:
                verify(client)
                assert command(client, "GET", "local-only") is None
            assert get("CURRENT").decode() == current

            # Conversion must ignore a retired tail without the source disks.
            inject_tail()
            # Disk 1 exhausts its nine physical data slots in the first weighted
            # round. The remaining placement must reach disk 2.
            weights = "0=1,1=127,2=1"
            if os.getenv("LAVIK_TEST_FAULTS_AVAILABLE") == "1":
                restore_disks(weights, "object-restore-block-installed")
                assert get("CURRENT").decode() == current
                # A failed image is disposable. Damage its staged bytes to
                # ensure the next attempt rewrites them from CURRENT.
                with open(striped[0], "r+b", buffering=0) as staged:
                    staged.seek(8 * 1024 * 1024 + 8192)
                    staged.write(b"interrupted conversion")
                    os.fsync(staged.fileno())
                first_candidates = set(list_keys("generation/"))
                assert all(
                    not key.endswith("/restore-from") for key in list_keys("blocks/")
                )
                blocked = subprocess.run(
                    [
                        binary,
                        "--threads=2",
                        "--no-pin-workers",
                        "--max-memory=2G",
                        "--logtostderr",
                        *[f"--data-file={p}" for p in striped],
                    ],
                    cwd=directory,
                    env=env,
                    capture_output=True,
                    timeout=40,
                )
                assert (
                    blocked.returncode == 1
                    and b"incomplete object restore" in blocked.stderr
                ), blocked.stderr[-4000:]
                restore_disks(None, "object-restore-before-publish")
                assert set(list_keys("generation/")) > first_candidates
                assert get("CURRENT").decode() == current
                # Another completed conversion can change CURRENT and collect
                # the abandoned candidate between attempts.
                with server(binary, args, devices[:1], env, directory) as client:
                    assert (
                        command(client, "SET", "between-attempts", "new source")
                        == b"OK"
                    )
                restore_disks("0=2", target=devices[:1])
                replacement = get("CURRENT").decode()
                assert replacement != current
                restore_disks(weights, "object-restore-after-publish")
                published = get("CURRENT").decode()
                assert published != replacement
                restore_disks()
                assert get("CURRENT").decode() == published
            else:
                restore_disks(weights)
            converted = get("CURRENT").decode()
            assert converted != current
            block_prefix = f"blocks/{converted}/"
            restored_slots = {
                tuple(map(int, key.removeprefix(block_prefix).split("/")[:-1]))
                for key in list_keys(block_prefix)
                if "/meta/" not in key and "/wal/" not in key
            }
            assert {(0, 1), (1, 9), (2, 1)} <= restored_slots, restored_slots
            assert all(slot < 10 for dev, slot in restored_slots if dev == 1)
            assert list_keys("generation/") == [f"generation/{converted}"]
            assert not list_keys(prefix)
            # Model the first post-restore commit losing its write on device
            # zero before the remaining devices publish. The prior common root
            # must still be readable on every device.
            root_offsets = [int(key.rsplit("/", 1)[1]) for key in pages[-2:]]
            with striped[0].open("r+b", buffering=0) as disk:
                disk.seek(root_offsets[0])
                disk.write(bytes(4096))
                os.fsync(disk.fileno())
                disk.seek(root_offsets[1])
                generation = struct.unpack_from("<Q", disk.read(4096), 24)[0]
                assert generation == root_generation, generation
            with server(binary, args, striped, env, directory) as client:
                verify(client)
                if os.getenv("LAVIK_TEST_FAULTS_AVAILABLE") == "1":
                    assert command(client, "GET", "between-attempts") == b"new source"
                assert command(client, "GET", "replaced") == b"new"
                assert command(client, "GET", "repair") == b"survives"
            restore_disks("0=3,1=1,2=1")
            reweighted = get("CURRENT").decode()
            assert reweighted != converted
            assert list_keys("generation/") == [f"generation/{reweighted}"]
            with server(binary, args, striped, env, directory) as client:
                verify(client)
                assert (
                    command(client, "SET", "after-restore", "written on three disks")
                    == b"OK"
                )
            # Neither a clean nor a crashed archived run can vouch for
            # writes made later without a provider. Reattach with fresh
            # generations; the eventual single-disk restore must see both.
            for phase in ("clean", "dirty"):
                if phase == "dirty":
                    with server(binary, args, striped, env, directory, crash=True):
                        pass
                previous = get("CURRENT")
                with server(binary, [], striped, env, directory) as client:
                    assert command(client, "SET", f"detached-{phase}", phase) == b"OK"
                assert get("CURRENT") == previous
                with server(binary, args, striped, env, directory):
                    pass
                assert get("CURRENT") != previous
            # Replace one disk with a blank disk of the same capacity, and
            # reorder paths. The archived IDs and set identity must survive.
            mixed = [striped[2], devices[5], striped[1]]
            previous = get("CURRENT")
            archived = set(list_keys(""))
            restore_disks(
                "0=5", target=mixed, local=True, error=b"change published weights"
            )
            restore_disks(target=mixed, local=True)
            assert get("CURRENT") == previous and set(list_keys("")) == archived
            with server(binary, args, mixed, env, directory) as client:
                verify(client)
                assert (
                    command(client, "GET", "after-restore") == b"written on three disks"
                )
            assert get("CURRENT") == previous
            # Recover without the three source devices. This exercises the
            # canonical epoch/root across multiple disks and a live append to
            # the previously restored generation.
            single = devices[4:5]
            restore_disks(target=single)
            assert get("CURRENT").decode() != reweighted
            with server(binary, args, single, env, directory) as client:
                verify(client)
                assert (
                    command(client, "GET", "after-restore") == b"written on three disks"
                )
                assert command(client, "MGET", "detached-clean", "detached-dirty") == [
                    b"clean",
                    b"dirty",
                ]
            print(
                f"{provider}: same-layout local restore, cross-layout conversion and in-place reweight passed",
                flush=True,
            )
        if os.getenv("LAVIK_TEST_FAULTS_AVAILABLE") == "1":
            check_parallel_flush(
                binary,
                args,
                single if restore else devices[:1],
                env,
                directory,
                list_keys,
                get,
            )
            check_delete_progress(
                binary,
                args,
                single if restore else devices[:1],
                env,
                directory,
                list_keys,
                get,
            )
    print(
        f"{provider}: server publication, restart and local flush reconciliation passed",
        flush=True,
    )
