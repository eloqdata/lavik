#!/usr/bin/env python3
# Copyright (C) 2026 EloqData Inc.
# SPDX-License-Identifier: Apache-2.0

"""Deleting small keys at the memory limit makes room for writes."""

import argparse
import contextlib
from pathlib import Path
import signal
import subprocess
import tempfile
import time

from defrag_payload_e2e import Client, free_ports

BATCH = 500
MEMORY = 352 * 1024 * 1024


def command(client, *args):
    return client.batch([[str(a).encode() for a in args]])[0]


def stat(client, name, section="STATS"):
    for line in command(client, "INFO", section).splitlines():
        if line.startswith(name.encode() + b":"):
            return int(line.split(b":", 1)[1])
    raise AssertionError(f"INFO {section} has no {name}")


class CountingClient(Client):
    """Counts refused writes instead of failing on the first error reply."""

    def accepted(self, prefix, first):
        self.socket.sendall(
            b"".join(
                b"*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$1\r\nv\r\n" % (len(key), key)
                for key in (b"%s:%d" % (prefix, i) for i in range(first, first + BATCH))
            )
        )
        replies = [self.stream.readline() for _ in range(BATCH)]
        for reply in replies:
            assert reply == b"+OK\r\n" or reply.startswith(b"-OOM"), reply
        return replies.count(b"+OK\r\n")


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
                "--threads=2",
                "--no-pin-workers",
                f"--max-memory={MEMORY}",
                f"--data-file={path / 'data'}",
                "--logtostderr",
            ],
            stdout=log,
            stderr=subprocess.STDOUT,
        )
    client = None
    try:
        deadline = time.monotonic() + 60
        while client is None:
            assert process.poll() is None, (path / "server.log").read_text()
            assert time.monotonic() < deadline, "server startup"
            try:
                client = CountingClient(port)
            except OSError:
                time.sleep(0.05)
        yield client
    finally:
        if client:
            client.close()
        process.send_signal(signal.SIGTERM)
        try:
            process.wait(timeout=60)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            raise


def fill(client):
    first = 0
    while client.accepted(b"key", first) == BATCH:
        first += BATCH
    return first


def deleted(key):
    # Every third key leaves all blocks about two thirds live. Defrag does not
    # compact such blocks on its own, and their tombstones must stay until then.
    return key % 3 == 0


def delete(client, keys, selected=deleted):
    for first in range(0, keys, BATCH):
        command(
            client,
            "DEL",
            *(f"key:{i}" for i in range(first, first + BATCH) if selected(i)),
        )


def deletions_during_a_round(binary):
    """A round that ran too early is repeated without the usual pause."""
    with tempfile.TemporaryDirectory(prefix="lavik-raider-memory-") as directory:
        path = Path(directory)
        with (path / "data").open("wb") as disk:
            disk.truncate(2 * 1024 * 1024 * 1024)
        # Each start opens new blocks. No block may hold data of two kinds,
        # because defrag must have nothing to do when the round ends.
        with server(binary, path) as client:
            keys = 0
            while stat(client, "used_memory", "MEMORY") < MEMORY * 85 // 100:
                for _ in range(20):
                    assert client.accepted(b"key", keys) == BATCH
                    keys += BATCH
        with server(binary, path) as client:
            # The sweep reads these blocks after the ones above.
            for first in range(0, 24 * 2000, 100):
                pairs = [(f"large:{i}", "v" * 4000) for i in range(first, first + 100)]
                assert command(client, "MSET", *sum(pairs, ())) == b"OK"
            while client.accepted(b"rest", keys) == BATCH:
                keys += BATCH
        with server(binary, path) as client:
            assert command(client, "TOMBRAIDER", "SLEEP", 1000) == b"OK"
            # Enough tombstones to start a round, but not to free a block.
            delete(client, keys)
            deadline = time.monotonic() + 120
            while stat(client, "tomb_raider_memory_rounds") == 0:
                assert time.monotonic() < deadline, "no early round"
                time.sleep(0.05)
            started = time.monotonic()
            time.sleep(8)
            assert command(client, "TOMBRAIDER", "SLEEP", 5000) == b"OK"
            delete(client, keys, lambda key: not deleted(key))
            time.sleep(1)
            while stat(client, "defrag_active") + stat(client, "defrag_pending"):
                assert time.monotonic() < deadline, "defrag does not end"
                time.sleep(0.05)
            assert command(client, "TOMBRAIDER", "SLEEP", 0) == b"OK"
            assert stat(client, "tomb_raider_rounds") == 0, "round ended too early"
            while stat(client, "tomb_raider_rounds") == 0:
                assert time.monotonic() < deadline, "the round does not end"
                time.sleep(0.05)
            # The pause would take nine times as long as the round.
            ended = time.monotonic()
            while (
                stat(client, "tomb_raider_memory_rounds") < 2
                or client.accepted(b"new", 0) < BATCH
            ):
                waited = time.monotonic() - ended
                assert waited < 5 * (ended - started), "no second round"
                time.sleep(0.2)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("server")
    args = parser.parse_args()
    deletions_during_a_round(args.server)
    with tempfile.TemporaryDirectory(prefix="lavik-raider-memory-") as directory:
        path = Path(directory)
        with (path / "data").open("wb") as disk:
            disk.truncate(2 * 1024 * 1024 * 1024)
        with server(args.server, path) as client:
            keys = fill(client)
            assert keys > 10 * BATCH, keys
            # A disabled scheduler stays disabled, whatever memory needs.
            assert command(client, "TOMBRAIDER", "OFF") == b"OK"
            delete(client, keys)
            time.sleep(5)
            assert stat(client, "tomb_raider_memory_rounds") == 0
            assert client.accepted(b"off", 0) < BATCH

            assert command(client, "TOMBRAIDER", "ON") == b"OK"
            # Writes must get back most of what the deletions freed, not only a
            # few slots.
            deadline = time.monotonic() + 180
            attempt = written = 0
            while written < keys // 6:
                assert time.monotonic() < deadline, (written, keys)
                accepted = client.accepted(b"new%d" % attempt, 0)
                attempt += 1
                written += accepted
                if accepted < BATCH:
                    time.sleep(0.5)
            assert stat(client, "tomb_raider_memory_rounds") > 0
        with server(args.server, path) as client:
            for first in range(0, keys, BATCH):
                values = command(
                    client, "MGET", *(f"key:{i}" for i in range(first, first + BATCH))
                )
                for i, value in enumerate(values, first):
                    assert value == (None if deleted(i) else b"v"), (i, value)


if __name__ == "__main__":
    main()
