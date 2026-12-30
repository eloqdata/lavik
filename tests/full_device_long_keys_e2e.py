#!/usr/bin/env python3
# Copyright (C) 2026 EloqData Inc.
# SPDX-License-Identifier: Apache-2.0

"""Defrag moves long keys while a write of a long key waits for a block.

Long keys have records and an append stream of their own. A write that waits for
a block can wait for defrag to free one, so defrag must not wait for that write.
Defrag must also end on a device that is full of live long keys.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor
import contextlib
from pathlib import Path
import random
import tempfile
import time

from full_device_delete_e2e import CountingClient, server

BLOCK = 8 * 1024 * 1024
KEYS = 500
CLIENTS = 50
FILLER = [[b"SET", b"filler:%d" % i, b"f" * 4000] for i in range(500)]
PAUSE_SECONDS = 60


def key(number):
    return b"%08d" % number + b"k" * 60_000


def run(port, commands):
    """Every new long key waits for the disk, so use many connections."""
    with contextlib.ExitStack() as stack:
        clients = [
            stack.enter_context(contextlib.closing(CountingClient(port)))
            for _ in range(CLIENTS)
        ]
        with ThreadPoolExecutor(CLIENTS) as pool:
            jobs = [
                pool.submit(client.batch, commands[i::CLIENTS])
                for i, client in enumerate(clients)
            ]
            return {reply for job in jobs for reply in job.result()}


def info(client):
    lines = client.batch([[b"INFO"]])[0].splitlines()
    return dict(line.split(b":", 1) for line in lines if b":" in line)


def verify(client, live):
    assert client.batch([[b"DBSIZE"]]) == [b"%d" % (len(live) + len(FILLER))]
    for number in range(KEYS + 1):
        expected = b"%d" % number if number in live else None
        assert client.batch([[b"GET", key(number)]]) == [expected], number


def fill(client, first):
    """Writes new keys that need one and a half pages until one is refused."""
    stored = []
    while True:
        numbers = range(first, first + 50)
        first += 50
        keys = [b"%020d" % number + b"k" * 5980 for number in numbers]
        replies = client.batch([[b"SET", name, b"v"] for name in keys])
        stored += [name for name, reply in zip(keys, replies) if reply == b"OK"]
        errors = [reply for reply in replies if reply != b"OK"]
        assert all(b"disk space" in reply for reply in errors), errors[0]
        if errors:
            return stored


def verify_refusal(binary):
    """A write gets a reply when the device holds nothing but live long keys."""
    with tempfile.TemporaryDirectory(prefix="lavik-long-keys-") as directory:
        path = Path(directory)
        with (path / "data").open("wb") as disk:
            disk.truncate(20 * BLOCK)
        with server(binary, path, workers=4) as client:
            port = client.socket.getpeername()[1]
            with contextlib.ExitStack() as stack:
                clients = [
                    stack.enter_context(contextlib.closing(CountingClient(port)))
                    for _ in range(8)
                ]
                for writer in clients:
                    writer.socket.settimeout(120)
                with ThreadPoolExecutor(8) as pool:
                    jobs = [
                        pool.submit(fill, writer, i * 10**9)
                        for i, writer in enumerate(clients)
                    ]
                    stored = [name for job in jobs for name in job.result()]
            assert client.batch([[b"DBSIZE"]]) == [b"%d" % len(stored)]
            for name in stored[::50]:
                assert client.batch([[b"GET", name]]) == [b"v"], name[:20]


def verify_relocation(binary):
    live = set(range(KEYS))
    with tempfile.TemporaryDirectory(prefix="lavik-long-keys-") as directory:
        path = Path(directory)
        with (path / "data").open("wb") as disk:
            disk.truncate(32 * BLOCK)
        with server(binary, path, workers=1) as client:
            port = client.socket.getpeername()[1]
            sets = [[b"SET", key(n), b"%d" % n] for n in live]
            assert run(port, sets) == {b"OK"}
            # Old filler makes the block with these records mostly garbage, so
            # defrag removes them and then their tombstones can go.
            client.batch(FILLER)
            deleted = random.Random(1).sample(range(KEYS), KEYS * 7 // 10)
            assert run(port, [[b"DEL", key(n)] for n in deleted]) == {b"1"}
            client.batch(FILLER * 3)
            live.difference_update(deleted)
        with server(
            binary,
            path,
            workers=1,
            LAVIK_TX_ACTIVE_BLOCK_PAUSE_MS=str(PAUSE_SECONDS * 1000),
        ) as client:
            started = time.monotonic()
            port = client.socket.getpeername()[1]
            with contextlib.closing(CountingClient(port)) as writer:
                value = b"%d" % KEYS
                writer.socket.sendall(
                    b"*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n"
                    % (len(key(KEYS)), key(KEYS), len(value), value)
                )
                log = path / "server.log"
                marker = "LAVIK_TX_ACTIVE_BLOCK_PAUSE_MS pausing foreground allocation"
                while marker not in log.read_text():
                    assert time.monotonic() < started + 10, log.read_text()
                    time.sleep(0.05)
                # The record of a long key is garbage once its tombstone is gone
                # and no block with older records of the key is left.
                for setting in ([b"INTERVAL", b"200"], [b"BLOCK-SLEEP", b"0"]):
                    assert client.batch([[b"TOMBRAIDER", *setting]]) == [b"OK"]
                # Storage collects these records step by step before defrag runs.
                idle = 0
                rewritten = False
                stats = None
                while idle < 30:
                    assert time.monotonic() < started + PAUSE_SECONDS * 3 / 4, stats
                    time.sleep(0.1)
                    stats = info(client)
                    done = int(stats[b"tomb_raider_reaped"]) == len(deleted)
                    busy = stats[b"defrag_active"] + stats[b"defrag_pending"] != b"00"
                    idle = 0 if busy or not done else idle + 1
                    if done and not rewritten:
                        client.batch(FILLER * 10)
                        rewritten = True
                writer.socket.settimeout(PAUSE_SECONDS * 2)
                assert writer.response() == b"OK"
            live.add(KEYS)
            verify(client, live)
        with server(binary, path, workers=1) as client:
            verify(client, live)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("server")
    parser.add_argument(
        "--faults", action=argparse.BooleanOptionalAction, default=False
    )
    args = parser.parse_args()
    verify_refusal(args.server)
    if args.faults:
        verify_relocation(args.server)
    else:
        print("skipped concurrent relocation because allocation pauses are disabled")


if __name__ == "__main__":
    main()
