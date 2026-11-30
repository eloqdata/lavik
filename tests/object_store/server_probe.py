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
    binary, provider, port, container, account, secret, devices, list_keys, remove, get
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
        with server(binary, args, devices[:1], env, directory) as client:
            assert command(client, "SELECT", 1) == b"OK"
            assert command(client, "SET", "obsolete", "value") == b"OK"
            assert command(client, "FLUSHDB") == b"OK"
            assert command(client, "SELECT", 0) == b"OK"
            assert command(client, "MSET", "x", "one", "y", "two") == b"OK"
            assert command(client, "SET", long_key, b"external key") == b"OK"
            assert command(client, "FUNCTION", "LOAD", library) == b"archived"
        current = get("CURRENT").decode()
        prefix = f"blocks/{current}/"
        before = set(list_keys(prefix))
        with server(binary, args, devices[:1], env, directory) as client:
            verify(client)
            assert command(client, "SET", "repair", "survives") == b"OK"
        # Recreate the observable state after local fdatasync and before PUT.
        new = [k for k in set(list_keys(prefix)) - before if "/meta/" not in k]
        chain = next(k.rsplit("_", 1)[0] + "_" for k in new if b"survives" in get(k))
        missing = max(list_keys(chain), key=lambda k: int(k.rsplit("_", 1)[1]))
        remove(missing)
        with server(binary, args, devices[:1], env, directory) as client:
            verify(client)
            assert command(client, "GET", "repair") == b"survives"
            assert missing in list_keys(prefix)
        assert get("CURRENT").decode() == current
    print(
        f"{provider}: server publication, restart and local flush reconciliation passed",
        flush=True,
    )
