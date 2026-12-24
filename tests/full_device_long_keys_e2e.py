#!/usr/bin/env python3
# Copyright (C) 2026 EloqData Inc.
# SPDX-License-Identifier: Apache-2.0

"""Defrag moves long keys while a write of a long key waits for a block.

Long keys have records and an append stream of their own. A write that waits for
a block can wait for defrag to free one, so defrag must not wait for that write.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor
import contextlib
import os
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


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("server")
    binary = parser.parse_args().server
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
        os.environ["LAVIK_TX_ACTIVE_BLOCK_PAUSE_MS"] = str(PAUSE_SECONDS * 1000)
        with server(binary, path, workers=1) as client:
            started = time.monotonic()
            port = client.socket.getpeername()[1]
            with contextlib.closing(CountingClient(port)) as writer:
                value = b"%d" % KEYS
                writer.socket.sendall(
                    b"*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n"
                    % (len(key(KEYS)), key(KEYS), len(value), value)
                )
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
        del os.environ["LAVIK_TX_ACTIVE_BLOCK_PAUSE_MS"]
        with server(binary, path, workers=1) as client:
            verify(client, live)


if __name__ == "__main__":
    main()
