# Copyright (C) 2026 EloqData Inc.
# SPDX-License-Identifier: Apache-2.0
"""Exercise archive publication using the real server and disposable storage paths."""

import fcntl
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


def current_generation(raw):
    return raw.partition(b"\n")[0].decode()


def dirty_slots(path):
    # All probe devices have a single page pair per bitmap. Select the
    # latest sequence before interpreting the page role.
    with Path(path).open("rb", buffering=0) as disk:
        disk.seek(71 * 4096)
        page = max(
            [disk.read(4096), disk.read(4096)],
            key=lambda p: struct.unpack_from("<Q", p, 24)[0],
        )
    if struct.unpack_from("<H", page, 12)[0] != 6:
        return set()
    return {
        slot
        for slot in range(8 * struct.unpack_from("<I", page, 20)[0])
        if page[40 + slot // 8] & (1 << (slot % 8))
    }


def check_delete_progress(binary, args, target, env, directory, list_keys, get):
    clear = Path(directory) / "hold-archive-clear"
    retire = Path(directory) / "hold-retire-delete"
    holds = {
        "LAVIK_HOLD_ARCHIVE_CLEAR": str(clear),
        "LAVIK_HOLD_ARCHIVE_RETIRE": str(retire),
    }
    prefix = f"blocks/{current_generation(get('CURRENT'))}/"

    def reached(variable):
        wait_for(
            lambda: f"fault pause reached: {variable}"
            in (Path(directory) / "server.log").read_text(),
            f"archive deletion did not reach {variable}",
            timeout=15,
        )

    with server(binary, args, target, env | holds, directory) as client:
        # This value spans two extents. Both must reach the archive
        # before HSET returns. Keep the local dirty-bit clears outstanding.
        existing = set(list_keys(prefix + "0/"))
        clear.touch()
        retire.touch()
        try:
            value = b"pending-delete-probe" * (500 * 1024)
            assert command(client, "HSET", "{delete}extent", "f", value) == b"1"
            reached("LAVIK_HOLD_ARCHIVE_CLEAR")
            old_extents = {
                k
                for k in set(list_keys(prefix + "0/")) - existing
                if k.endswith("/8192") and b"pending-delete-probe" in get(k)
            }
            assert len(old_extents) == 2, old_extents
            old_slots = {int(k.split("/")[-3]) for k in old_extents}
            assert old_slots <= dirty_slots(target[0])
            assert not list_keys(prefix + "wal/")
            # Fill and seal more ordinary blocks on this worker than
            # it has write buffers while dirty-bit clearing is paused.
            for i in range(6):
                writes = [[b"SET", b"{delete}inline", bytes([i]) * 4096]] * 256
                for _ in range(8):
                    assert client.batch(writes) == [b"OK"] * len(writes)
                drain(client)
            assert command(client, "HSET", "{delete}extent", "f", "retired") == b"0"
            drain(client)
            clear.unlink()
            reached("LAVIK_HOLD_ARCHIVE_RETIRE")
            # The retirement owns the old slots but has released the
            # device lock. A fresh extent can allocate from this disk.
            other = b"independent-allocation" * (450 * 1024)
            assert command(client, "HSET", "{delete}other", "f", other) == b"1"
            assert old_slots <= dirty_slots(target[0])
            assert all(b"pending-delete-probe" in get(k) for k in old_extents)
            assert command(client, "HGET", "{delete}other", "f") == other
        finally:
            clear.unlink(missing_ok=True)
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
        # Recover fragments written with concurrent ordinary-block flushes.
        source_args = [*replace, "--flush-depth=3"] if restore else replace
        with server(binary, source_args, devices[:1], env, directory) as client:
            # A single small record in a fresh store leaves its slot active.
            # After the churn workload a flushed slot can already be sealed.
            prefix = f"blocks/{current_generation(get('CURRENT'))}/"
            assert command(client, "SET", "dirty-probe", "first-flush") == b"OK"

            def first_flush_is_marked():
                for fragment in list_keys(prefix + "0/"):
                    if b"first-flush" in get(fragment):
                        return int(fragment.split("/")[-3]) in dirty_slots(devices[0])
                return False

            wait_for(first_flush_is_marked, "active flush has no dirty bit")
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
        initial = get("CURRENT")
        current = current_generation(initial)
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
            # The same if the previous owner of the disk publishes CURRENT while
            # the replacement waits for the disk.
            waiting = Path(directory) / "waiting.log"
            owner = os.open(devices[0], os.O_RDONLY | os.O_EXCL)
            fcntl.flock(owner, fcntl.LOCK_EX)
            remove("CURRENT")
            with waiting.open("wb") as log:
                late = subprocess.Popen(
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
                    stdout=log,
                    stderr=subprocess.STDOUT,
                )
            try:
                wait_for(
                    lambda: "is in use; waiting" in waiting.read_text(),
                    "the replacement does not wait for the disk",
                )
                put("CURRENT", initial)
                os.close(owner)
                assert late.wait(timeout=40) == 1
            finally:
                late.kill()
                late.wait()
            assert (
                "replacing a local storage set requires a fresh object namespace"
                in waiting.read_text()
            ), waiting.read_text()[-4000:]
            disk.seek(0)
            assert disk.read(4096) == label
        assert current_generation(get("CURRENT")) == current
        prefix = f"blocks/{current}/"

        def binding_pages(generation):
            # Both local archive slots live in the first 8 MiB on these disks.
            with devices[0].open("rb") as disk:
                metadata = disk.read(8 * 1024 * 1024)
            return {
                offset: metadata[offset : offset + 4096]
                for offset in range(0, len(metadata), 4096)
                if generation.encode() in metadata[offset : offset + 128]
            }

        # A normal shutdown clears local dirty bits. The next start still
        # repairs fixed pages without rotating the local binding.
        assert not dirty_slots(devices[0])
        binding = binding_pages(current)
        assert binding and not list_keys(prefix + "wal/")
        fixed_page = min(list_keys(prefix + "meta/0/"))
        original_page = get(fixed_page)
        remove(fixed_page)
        with server(binary, args, devices[:1], env, directory):
            assert current_generation(get("CURRENT")) == current
            assert get("CURRENT") != initial
            assert get(fixed_page) == original_page
            assert binding_pages(current) == binding
        assert binding_pages(current) == binding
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

            # Simulate a PUT arriving after retirement and GC. Normal
            # startup leaves the stale bytes alone. Restore must filter them.
            tomb = get(prefix + "meta/0/tomb/0")
            retired = next(
                (slot, epoch)
                for slot, (epoch,) in enumerate(struct.iter_unpack("<Q", tomb[40:]))
                if epoch
            )
            leftover = f"{prefix}0/{retired[0]}/{retired[1]}/16384"
            put(leftover, b"late obsolete fragment")
            with server(binary, args, devices[:1], env, directory) as client:
                assert list_keys(leftover) == [leftover]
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
            drain(client)
        # A compaction or promotion can seal the slot containing "repair"
        # while we query the provider. Remove only a dirty slot's last
        # committed fragment, matching its header against the local A/B pair
        # so a second, still in-flight tail cannot turn this into a gap.
        dirty = dirty_slots(devices[0])
        new = [
            key
            for key in set(list_keys(prefix + "0/")) - before
            if int(key.split("/")[-3]) in dirty
        ]
        with devices[0].open("rb", buffering=0) as disk:
            for missing in sorted(
                new, key=lambda k: int(k.split("/")[-1]), reverse=True
            ):
                slot = int(missing.split("/")[-3])
                disk.seek(slot * (8 << 20))
                latest = max(
                    (disk.read(4096), disk.read(4096)),
                    key=lambda page: struct.unpack_from("<I", page, 48)[0],
                )
                fragment = get(missing)
                if fragment[:4096] == latest:
                    break
            else:
                raise AssertionError(f"no matching dirty tail in {new}, dirty={dirty}")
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
            assert get(missing) == fragment
            assert not list_keys(prefix + "wal/")
            assert list_keys(unmarked) == [unmarked]
            remove(unmarked)
            assert missing_page in list_keys(prefix)
        assert current_generation(get("CURRENT")) == current
        if restore:
            # A nonempty scan bitmap exists locally after this workload. Only
            # epoch and system-root pages should have reached object storage.
            # The system-root A/B pair is the final archived pair; the local
            # bitmap follows it on disk, even when one of its pages is blank.
            pages = sorted(
                (
                    key
                    for key in list_keys(prefix + "meta/0/")
                    if key.removeprefix(prefix + "meta/0/").isdigit()
                ),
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
            previous = get("CURRENT")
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
            assert get("CURRENT") == previous and set(list_keys("")) == archived
            with server(binary, args, devices[:1], env, directory) as client:
                verify(client)
                assert command(client, "GET", "local-only") is None
            # The first writable open isolates late requests and leaves the
            # previous generation intact until offline conversion.
            assert current_generation(get("CURRENT")) != current
            assert f"generation/{current}" in list_keys("generation/")
            assert list_keys(prefix)
            current = current_generation(get("CURRENT"))
            prefix = f"blocks/{current}/"
            # Disk 1 exhausts its nine physical data slots in the first weighted
            # round. The remaining placement must reach disk 2.
            weights = "0=1,1=127,2=1"
            if os.getenv("LAVIK_TEST_FAULTS_AVAILABLE") == "1":
                restore_disks(weights, "object-restore-block-installed")
                assert current_generation(get("CURRENT")) == current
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
                assert current_generation(get("CURRENT")) == current
                # Another completed conversion can change CURRENT and collect
                # the abandoned candidate between attempts.
                with server(binary, args, devices[:1], env, directory) as client:
                    assert (
                        command(client, "SET", "between-attempts", "new source")
                        == b"OK"
                    )
                # Reweighting uses the same baseline publisher as server
                # startup. The local binding must be durable on both sides
                # of the switch, even if the process never sees completion.
                before = get("CURRENT")
                registered = set(list_keys("generation/"))
                restore_disks(
                    "0=2", "object-baseline-before-publish", target=devices[:1]
                )
                assert get("CURRENT") == before
                (abandoned,) = set(list_keys("generation/")) - registered
                assert binding_pages(abandoned.removeprefix("generation/"))
                restore_disks(
                    "0=2", "object-baseline-after-publish", target=devices[:1]
                )
                replacement = current_generation(get("CURRENT"))
                assert replacement != current and binding_pages(replacement)
                with server(binary, args, devices[:1], env, directory) as client:
                    assert current_generation(get("CURRENT")) == replacement
                    assert command(client, "GET", "between-attempts") == b"new source"
                restore_disks(target=devices[:1])
                assert list_keys("generation/") == [f"generation/{replacement}"]
                restore_disks(weights, "object-restore-after-publish")
                published = current_generation(get("CURRENT"))
                assert published != replacement
                restore_disks()
                assert current_generation(get("CURRENT")) == published
            else:
                restore_disks(weights)
            converted = current_generation(get("CURRENT"))
            assert converted != current
            block_prefix = f"blocks/{converted}/"
            restored_slots = {
                tuple(map(int, key.removeprefix(block_prefix).split("/")[:2]))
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
            reweighted = current_generation(get("CURRENT"))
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
                assert current_generation(get("CURRENT")) != current_generation(
                    previous
                )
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
            assert current_generation(get("CURRENT")) != current_generation(previous)
            # Recover without the three source devices. This exercises the
            # canonical epoch/root across multiple disks and a live append to
            # the previously restored generation.
            single = devices[4:5]
            restore_disks(target=single)
            assert current_generation(get("CURRENT")) != reweighted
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
