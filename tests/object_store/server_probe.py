# Copyright (C) 2026 EloqData Inc.
# SPDX-License-Identifier: Apache-2.0
"""Exercise archive publication using the real server and disposable raw disks."""

import os
import subprocess
import sys
import tempfile
from contextlib import contextmanager
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from defrag_payload_e2e import Client, free_ports
from tx_commit_retry_e2e import command, wait_for


@contextmanager
def server(binary, arguments, devices, env, directory):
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
                # The repair assertion addresses a particular physical slot.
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
            proc.terminate()
            try:
                proc.wait(timeout=60)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise
            if proc.returncode not in (0, -15):
                raise AssertionError(log_path.read_text()[-4000:])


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

    def verify(client):
        assert command(client, "MGET", "x", "y") == [b"one", b"two"]
        assert command(client, "GET", long_key) == b"external key"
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
        with server(binary, replace, devices[:1], env, directory) as client:
            assert command(client, "SELECT", 1) == b"OK"
            assert command(client, "SET", "obsolete", "value") == b"OK"
            assert command(client, "FLUSHDB") == b"OK"
            assert command(client, "SELECT", 0) == b"OK"
            assert command(client, "MSET", "x", "one", "y", "two") == b"OK"
            assert command(client, "SET", long_key, b"external key") == b"OK"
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
        before = set(list_keys(prefix))
        with server(binary, args, devices[:1], env, directory) as client:
            verify(client)
            assert command(client, "SET", "repair", "survives") == b"OK"

            def repair_is_marked():
                for mark in list_keys(prefix + "wal/"):
                    device, slot = mark.rsplit("/", 2)[-2:]
                    for fragment in list_keys(f"{prefix}{device}/{slot}_"):
                        if b"survives" in get(fragment):
                            assert get(mark) == b""
                            return True
                return False

            wait_for(repair_is_marked, "active flush has no slot marker")
        # Recreate the observable state after local fdatasync and before PUT.
        new = [
            k
            for k in set(list_keys(prefix)) - before
            if "/meta/" not in k and "/wal/" not in k
        ]
        chain = next(k.rsplit("_", 1)[0] + "_" for k in new if b"survives" in get(k))
        missing = max(list_keys(chain), key=lambda k: int(k.rsplit("_", 1)[1]))
        slot = missing.removeprefix(prefix).split("_")[0]
        assert len(slot.split("/")) == 2
        marker = prefix + "wal/00000000-0000-4000-8000-000000000001/" + slot
        put(marker, b"")
        # Deliberately malformed, unmarked fragment: ordinary reconciliation
        # must never enumerate the generation-wide block prefix.
        unmarked = prefix + "unmarked-canary"
        put(unmarked, b"")
        remove(missing)
        with server(binary, args, devices[:1], env, directory) as client:
            verify(client)
            assert command(client, "GET", "repair") == b"survives"
            assert missing in list_keys(prefix)
            assert not list_keys(marker)
            assert list_keys(unmarked) == [unmarked]
            remove(unmarked)
        assert get("CURRENT").decode() == current
    print(
        f"{provider}: server publication, restart and local flush reconciliation passed",
        flush=True,
    )
