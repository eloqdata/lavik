#!/usr/bin/env python3
# Copyright (C) 2026 EloqData Inc.
# SPDX-License-Identifier: Apache-2.0

"""Transactions acknowledged before the device filled up stay durable."""

import argparse
import contextlib
from pathlib import Path
import signal
import subprocess
import tempfile
import time
import urllib.request

from defrag_payload_e2e import Client, free_ports

BLOCK = 8 * 1024 * 1024
BLOCKS = 12
VALUE = b"v" * 1000
CLIENTS = 64
KEYS_PER_TRANSACTION = 3


class ReplyClient(Client):
    """Returns error replies instead of failing on them."""

    def response(self):
        head = self.stream.peek(1)[:1]
        return self.stream.readline()[:-2] if head == b"-" else super().response()


def request(*args):
    parts = [b"*%d\r\n" % len(args)]
    parts += [b"$%d\r\n%s\r\n" % (len(arg), arg) for arg in args]
    return b"".join(parts)


@contextlib.contextmanager
def server(binary, path):
    port, metrics = free_ports()
    with (path / "server.log").open("a") as log:
        process = subprocess.Popen(
            [
                binary,
                "--bind=127.0.0.1",
                f"--port={port}",
                f"--metrics-port={metrics}",
                "--threads=1",
                "--no-pin-workers",
                "--max-memory=1G",
                f"--data-file={path / 'data'}",
                "--logtostderr",
            ],
            stdout=log,
            stderr=subprocess.STDOUT,
        )
    try:
        deadline = time.monotonic() + 60
        while True:
            assert process.poll() is None, (path / "server.log").read_text()
            assert time.monotonic() < deadline, "server startup"
            try:
                ReplyClient(port).close()
                break
            except OSError:
                time.sleep(0.05)
        yield port, metrics
        process.send_signal(signal.SIGTERM)
        assert process.wait(timeout=60) == 0, "the server did not stop cleanly"
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()


def pending_commits(metrics):
    with urllib.request.urlopen(f"http://127.0.0.1:{metrics}/metrics") as reply:
        lines = reply.read().decode().splitlines()
    return sum(
        float(line.split()[-1])
        for line in lines
        if line.startswith("lavik_storage_tx_commits_pending")
    )


def fill(port):
    """Runs transactions on many connections until all of them are refused."""
    clients = [ReplyClient(port) for _ in range(CLIENTS)]
    committed = []
    active = list(range(CLIENTS))
    number = 0
    while active:
        for index in active:
            keys = [b"key:%d:%d" % (number, i) for i in range(KEYS_PER_TRANSACTION)]
            number += 1
            clients[index].pending = keys
            commands = [request(b"MULTI")]
            commands += [request(b"SET", key, VALUE) for key in keys]
            commands += [request(b"EXEC")]
            clients[index].socket.sendall(b"".join(commands))
        for index in list(active):
            replies = [
                clients[index].response() for _ in range(KEYS_PER_TRANSACTION + 2)
            ]
            result = replies[-1]
            if isinstance(result, list) and all(r == b"OK" for r in result):
                committed.append(clients[index].pending)
            else:
                active.remove(index)
    for client in clients:
        client.close()
    return committed


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("binary")
    binary = parser.parse_args().binary
    with tempfile.TemporaryDirectory(prefix="lavik-full-commit-") as directory:
        path = Path(directory)
        with (path / "data").open("wb") as data:
            data.truncate(BLOCKS * BLOCK)
        with server(binary, path) as (port, metrics):
            committed = fill(port)
            deadline = time.monotonic() + 20
            while pending := pending_commits(metrics):
                assert time.monotonic() < deadline, f"{pending} commits have no space"
                time.sleep(0.1)
        with server(binary, path) as (port, _):
            client = ReplyClient(port)
            for keys in committed:
                values = client.batch([(b"GET", key) for key in keys])
                assert values == [VALUE] * len(keys), keys
            client.close()
        print(f"{len(committed)} transactions survived the restart")


if __name__ == "__main__":
    main()
