#!/usr/bin/env python3
# Copyright (C) 2026 EloqData Inc.
# SPDX-License-Identifier: Apache-2.0

"""A server whose device is full starts again after keys have expired."""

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
BLOCKS = 32
RESERVE = 8
VALUE = b"v" * 4000
BATCH = 50


class TooSlow(Exception):
    """The deadline of the keys passed before the server had stopped."""


class CountingClient(Client):
    """Returns error replies instead of failing on them."""

    def response(self):
        head = self.stream.peek(1)[:1]
        return self.stream.readline()[:-2] if head == b"-" else super().response()


@contextlib.contextmanager
def server(binary, path, workers, *options):
    port, metrics = free_ports()
    with (path / "server.log").open("a") as log:
        process = subprocess.Popen(
            [
                binary,
                "--bind=127.0.0.1",
                f"--port={port}",
                f"--metrics-port={metrics}",
                f"--threads={workers}",
                "--no-pin-workers",
                "--max-memory=1G",
                f"--data-file={path / 'data'}",
                "--logtostderr",
                *options,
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
                client.metrics = metrics
            except OSError:
                time.sleep(0.05)
        yield client
        client.close()
        process.send_signal(signal.SIGTERM)
        assert process.wait(timeout=60) == 0, (path / "server.log").read_text()
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()


def store(client, keys, expire_at_ms=0, value=VALUE):
    """Returns whether all writes were accepted."""
    options = [b"PXAT", b"%d" % expire_at_ms] if expire_at_ms else []
    replies = client.batch([[b"SET", key, value, *options] for key in keys])
    for reply in replies:
        assert reply == b"OK" or b"disk space" in reply, reply
    return replies.count(b"OK") == len(keys)


def verify(client, live, gone, value=VALUE):
    for keys, expected in ((live, value), (gone, None)):
        for first in range(0, len(keys), BATCH):
            batch = keys[first : first + BATCH]
            values = client.batch([[b"GET", key] for key in batch])
            for key, value in zip(batch, values):
                assert value == expected, key


def available_blocks(client):
    with urllib.request.urlopen(f"http://127.0.0.1:{client.metrics}/metrics") as reply:
        lines = reply.read().decode().splitlines()
    name = "lavik_storage_available_bytes"
    return sum(float(li.split()[-1]) for li in lines if li.startswith(name)) / BLOCK


def check_deadline(expire_at_ms):
    if time.time() * 1000 >= expire_at_ms:
        raise TooSlow


def scenario(binary, workers, seconds):
    with tempfile.TemporaryDirectory(prefix="lavik-full-restart-") as directory:
        path = Path(directory)
        with (path / "data").open("wb") as disk:
            disk.truncate(BLOCKS * BLOCK)
        expire_at_ms = int((time.time() + seconds) * 1000)
        with server(binary, path, workers) as client:
            count = (BLOCKS - RESERVE) * BLOCK // len(VALUE) // 2 // BATCH * BATCH
            keys = [b"key:%d" % i for i in range(count)]
            for first in range(0, count, BATCH):
                assert store(client, keys[first : first + BATCH])
            # These new versions hide older ones without a deadline, so their
            # expiration needs a tombstone, and a tombstone needs space.
            hiding = keys[::20]
            live = [key for i, key in enumerate(keys) if i % 20]
            for first in range(0, len(hiding), BATCH):
                assert store(client, hiding[first : first + BATCH], expire_at_ms)
            # These have no older version and fill the device.
            filler = []
            while True:
                # Expired keys make room, so the device would never be full.
                check_deadline(expire_at_ms)
                batch = [
                    b"filler:%d" % i for i in range(len(filler), len(filler) + BATCH)
                ]
                filler += batch
                if not store(client, batch, expire_at_ms):
                    break
        check_deadline(expire_at_ms)
        time.sleep(max(0, expire_at_ms / 1000 + 0.5 - time.time()))
        with server(binary, path, workers) as client:
            verify(client, live, hiding + filler)
            deadline = time.monotonic() + 60
            while client.batch([[b"DEL", live[-1]]])[0] != b"1":
                assert time.monotonic() < deadline, "deletion refused"
                time.sleep(0.1)
            deleted = [live.pop()]
            while not store(client, [b"key:new"]):
                assert time.monotonic() < deadline, "write refused"
                time.sleep(0.1)
            live.append(b"key:new")
        with server(binary, path, workers) as client:
            # No older version came back.
            verify(client, live, hiding + filler + deleted)


def spent_reserve(binary, workers, seconds):
    """Deletions used up their part of the reserve before the keys expired."""
    with tempfile.TemporaryDirectory(prefix="lavik-full-restart-") as directory:
        path = Path(directory)
        with (path / "data").open("wb") as disk:
            disk.truncate(BLOCKS * BLOCK)
        # Long keys make large tombstones. Every block stays half live and
        # defrag is paused, so the deletions free no block.
        keys = [b"key:%05d:" % i + b"k" * 1990 for i in range(90_000)]
        value = b"v" * 500
        expire_at_ms = int((time.time() + seconds) * 1000)
        with server(binary, path, workers, "--defrag-paused") as client:
            hiding = [b"hiding:%d" % i for i in range(BATCH)]
            assert store(client, hiding)
            assert store(client, hiding, expire_at_ms)
            # A write can be refused for a moment before the device is full.
            count = attempts = 0
            while attempts < 20:
                if store(client, keys[count : count + BATCH], value=value):
                    count += BATCH
                    attempts = 0
                else:
                    attempts += 1
                    time.sleep(0.05)
            assert count < len(keys) - BATCH, "the device is not full"
            deleted = 0
            refused = []
            while not refused:
                batch = keys[deleted : deleted + 2 * BATCH : 2]
                assert deleted + 2 * BATCH < count, "the reserve is not used up"
                replies = client.batch([[b"DEL", key] for key in batch])
                refused = [reply for reply in replies if reply != b"1"]
                deleted += 2 * BATCH
            assert all(b"disk space" in reply for reply in refused), refused
        check_deadline(expire_at_ms)
        live = keys[1:count:2]
        time.sleep(max(0, expire_at_ms / 1000 + 0.5 - time.time()))
        for options in (["--defrag-paused"], []):
            with server(binary, path, workers, *options) as client:
                verify(client, live, hiding, value)
                if options:
                    continue
                deadline = time.monotonic() + 60
                while client.batch([[b"DEL", live[-1]]])[0] != b"1":
                    assert time.monotonic() < deadline, "deletion refused"
                    time.sleep(0.1)


def expired_segments(binary, workers, seconds):
    """Expired values of many segments give back all of their space."""
    with tempfile.TemporaryDirectory(prefix="lavik-full-restart-") as directory:
        path = Path(directory)
        with (path / "data").open("wb") as disk:
            disk.truncate(BLOCKS * BLOCK)
        # Their tombstones use up the reserve, see spent_reserve().
        keys = [b"key:%05d:" % i + b"k" * 1990 for i in range(40_000)]
        expire_at_ms = int((time.time() + seconds) * 1000)
        with server(binary, path, workers, "--defrag-paused") as client:
            for first in range(0, len(keys), BATCH):
                assert store(client, keys[first : first + BATCH], value=b"v")
            # More than half of the blocks that writes may use.
            large = []
            attempts = 0
            while attempts < 20:
                check_deadline(expire_at_ms)
                large.append(b"large:%d" % len(large))
                if store(client, large[-1:], expire_at_ms, b"l" * 1024 * 1024):
                    attempts = 0
                else:
                    attempts += 1
                    time.sleep(0.05)
            deleted = attempts = 0
            while attempts < 20:
                check_deadline(expire_at_ms)
                assert deleted < len(keys), "the reserve is not used up"
                reply = client.batch([[b"DEL", keys[deleted]]])[0]
                if reply == b"1":
                    deleted += 1
                    attempts = 0
                else:
                    assert b"disk space" in reply, reply
                    attempts += 1
                    time.sleep(0.05)
        check_deadline(expire_at_ms)
        time.sleep(max(0, expire_at_ms / 1000 + 0.5 - time.time()))
        with server(binary, path, workers) as client:
            verify(client, keys[deleted:], keys[:deleted] + large, b"v")
            # The other keys and the tombstones take up less than half.
            deadline = time.monotonic() + 120
            while (blocks := available_blocks(client)) < (BLOCKS - RESERVE) / 3:
                assert time.monotonic() < deadline, f"only {blocks} blocks are free"
                time.sleep(0.1)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("server")
    binary = parser.parse_args().server
    factor = 1
    tests = [
        (scenario, 1, 20),
        (spent_reserve, 1, 30),
        (expired_segments, 1, 30),
        (scenario, 4, 20),
        (spent_reserve, 4, 30),
    ]
    for test, workers, seconds in tests:
        while True:
            try:
                test(binary, workers, factor * seconds)
                break
            except TooSlow:
                # Start again with more time to fill the device.
                factor *= 2


if __name__ == "__main__":
    main()
