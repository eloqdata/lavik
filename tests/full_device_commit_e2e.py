#!/usr/bin/env python3
# Copyright (C) 2026 EloqData Inc.
# SPDX-License-Identifier: Apache-2.0

"""Multi-key writes on a full device: acknowledged transactions stay durable, and
a refused one is rolled back while the server keeps serving."""

import argparse
import concurrent.futures
import contextlib
from pathlib import Path
import random
import signal
import subprocess
import tempfile
import time
import urllib.request

from defrag_payload_e2e import Client, free_ports

BLOCK = 8 * 1024 * 1024
BLOCKS = 12
VALUE = b"v" * 1000
# Odd lengths use MSET, even ones MULTI and EXEC.
REUSE_VALUE_BYTES = (4001, 16000)
CLIENTS = 64
KEYS_PER_TRANSACTION = 3


class ReplyClient(Client):
    """Returns error replies instead of failing on them."""

    def response(self):
        head = self.stream.peek(1)[:1]
        return self.stream.readline()[:-2] if head == b"-" else super().response()

    def command(self, *args):
        return self.batch([args])[0]


def request(*args):
    parts = [b"*%d\r\n" % len(args)]
    parts += [b"$%d\r\n%s\r\n" % (len(arg), arg) for arg in args]
    return b"".join(parts)


@contextlib.contextmanager
def server(binary, path, threads=1):
    port, metrics = free_ports()
    with (path / "server.log").open("a") as log:
        process = subprocess.Popen(
            [
                binary,
                "--bind=127.0.0.1",
                f"--port={port}",
                f"--metrics-port={metrics}",
                f"--threads={threads}",
                "--no-pin-workers",
                "--max-memory=2G",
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


def metric(metrics, name):
    with urllib.request.urlopen(f"http://127.0.0.1:{metrics}/metrics") as reply:
        lines = reply.read().decode().splitlines()
    return sum(float(line.split()[-1]) for line in lines if line.startswith(name))


def pending_commits(metrics):
    return metric(metrics, "lavik_storage_tx_commits_pending")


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


def refuse_multi_key_writes(port):
    """Every MSET writes small new keys before a large one that does not fit."""
    client = ReplyClient(port)
    # Opens a transaction block on each worker, for the small keys below.
    for number in range(4):
        pairs = [
            part for i in range(64) for part in (b"first:%d:%d" % (number, i), b"1")
        ]
        assert client.command(b"MSET", *pairs) == b"OK"
    # A fast client is refused for a moment before the device is really full.
    number = refused = 0
    while refused < 40:
        reply = client.command(b"SET", b"fill:%d" % number, b"f" * 200_000)
        refused = 0 if reply == b"OK" else refused + 1
        number += 1
    client.close()

    def write(writer):
        client = ReplyClient(port)
        refused = 0
        for number in range(25):
            # Keys that never existed: their rollback must not need any space.
            keys = [b"part:%d:%d:%d" % (writer, number, i) for i in range(8)]
            pairs = [part for key in keys for part in (key, b"1")]
            large = b"large:%d:%d" % (writer, number)
            reply = client.command(b"MSET", *pairs, large, b"l" * 1_500_000)
            values = client.batch([(b"GET", key) for key in keys])
            if reply == b"OK":
                assert values == [b"1"] * 8, values
            else:
                assert reply == b"-ERR out of disk space", reply
                assert values == [None] * 8, values
                refused += 1
        client.close()
        return refused

    with concurrent.futures.ThreadPoolExecutor(8) as pool:
        refused = sum(pool.map(write, range(8)))
    assert refused, "no multi-key write was refused"
    return refused


def refuse_segmented_writes(port, metrics):
    """A refused write gives back the segments that it has already stored."""
    client = ReplyClient(port)
    value = b"v" * 100_001
    available = []
    for _ in range(6):
        number = refused = 0
        while refused < 60:
            keys = [b"%d:%d" % (number, i) for i in range(3)]
            number += 1
            reply = client.command(b"MSET", *(p for key in keys for p in (key, value)))
            assert reply in (b"OK", b"-ERR out of disk space"), reply
            refused += reply != b"OK"
        deadline = time.monotonic() + 60
        for first in range(number):
            keys = [b"%d:%d" % (first, i) for i in range(3)]
            while client.command(b"DEL", *keys)[:1] == b"-":
                assert time.monotonic() < deadline, "deletion refused"
                time.sleep(0.02)
        # The first round shows how much space the empty server gets back. The
        # open blocks can make a difference of one block.
        while True:
            free = metric(metrics, "lavik_storage_available_bytes")
            if available and free >= available[0] - BLOCK:
                break
            if not available and time.monotonic() > deadline - 55:
                break
            assert time.monotonic() < deadline, (available, free)
            time.sleep(0.1)
        available.append(free)
    client.close()
    return available[0]


def reuse_full_device(port):
    """Fills the device with multi-key writes, deletes everything, writes again.

    Each worker opens blocks of its own, and here there are as many workers as
    blocks in the reserve. The transactions span workers, so that the blocks of
    one worker need commit records in the blocks of the others.
    """

    def until_accepted(client, commands):
        deadline = time.monotonic() + 60
        while True:
            replies = client.batch(commands)
            if not any(isinstance(r, bytes) and r[:1] == b"-" for r in replies):
                return
            assert set(replies) & {b"-ERR out of disk space"}, replies
            assert time.monotonic() < deadline, "deletions made no room"
            time.sleep(0.05)

    def write(client, keys, value):
        if len(value) % 2:
            return client.command(b"MSET", *(p for key in keys for p in (key, value)))
        commands = [(b"SET", key, value) for key in keys]
        return client.batch([(b"MULTI",), *commands, (b"EXEC",)])[-1]

    def run(writer):
        client = ReplyClient(port)
        chance = random.Random(writer)
        stored, refused = [], 0
        while refused < 20:
            keys = [b"%d:%d:%d" % (writer, len(stored), i) for i in range(3)]
            stored.append(keys)
            reply = write(client, keys, b"v" * chance.choice(REUSE_VALUE_BYTES))
            if isinstance(reply, list):
                reply = next((r for r in reply if r != b"OK"), b"OK")
            assert reply in (b"OK", b"-ERR out of disk space"), reply
            refused += reply != b"OK"
        for keys in stored:
            until_accepted(client, [(b"DEL", *keys)])
        for number in range(200):
            pairs = [
                p for i in range(3) for p in (b"%d:%d" % (writer, i), b"%d" % number)
            ]
            until_accepted(client, [(b"MSET", *pairs)])
        client.close()
        return len(stored)

    with concurrent.futures.ThreadPoolExecutor(16) as pool:
        return sum(pool.map(run, range(16)))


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
    with tempfile.TemporaryDirectory(prefix="lavik-full-rollback-") as directory:
        path = Path(directory)
        with (path / "data").open("wb") as data:
            data.truncate(64 * BLOCK)
        with server(binary, path, threads=4) as (port, _):
            refused = refuse_multi_key_writes(port)
        print(f"{refused} refused multi-key writes were rolled back")
    with tempfile.TemporaryDirectory(prefix="lavik-full-segments-") as directory:
        path = Path(directory)
        with (path / "data").open("wb") as data:
            data.truncate(32 * BLOCK)
        with server(binary, path) as (port, metrics):
            free = refuse_segmented_writes(port, metrics)
        print(f"{free / BLOCK:.0f} blocks were free again after each round")
    with tempfile.TemporaryDirectory(prefix="lavik-full-reuse-") as directory:
        path = Path(directory)
        with (path / "data").open("wb") as data:
            data.truncate(40 * BLOCK)
        with server(binary, path, threads=8) as (port, metrics):
            reserve = metric(metrics, "lavik_storage_capacity_bytes") - metric(
                metrics, "lavik_storage_available_bytes"
            )
            # A quarter of the data blocks, because two for each worker are more.
            assert reserve == 9 * BLOCK, reserve
            written = reuse_full_device(port)
        with server(binary, path, threads=8) as (port, _):
            client = ReplyClient(port)
            assert client.command(b"DBSIZE") == b"48"
            for writer in range(16):
                keys = [b"%d:%d" % (writer, i) for i in range(3)]
                assert client.command(b"MGET", *keys) == [b"199"] * 3, writer
            client.close()
        print(f"the space of {written} multi-key writes was used again")


if __name__ == "__main__":
    main()
