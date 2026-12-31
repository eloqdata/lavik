#!/usr/bin/env python3
# Copyright (C) 2026 EloqData Inc.
# SPDX-License-Identifier: Apache-2.0

"""A device full of live data accepts deletions, which make room for writes. A large
device that is almost empty accepts every write."""

import argparse
import contextlib
import os
from pathlib import Path
import random
import re
import signal
import subprocess
import tempfile
import time

from defrag_payload_e2e import Client, free_ports

BLOCK = 8 * 1024 * 1024
BLOCKS = 32
RESERVE = 8
VALUE_BYTES = 4000
RECORD_BYTES = VALUE_BYTES + 104
BATCH = 50


class CountingClient(Client):
    """Returns error replies instead of failing on them."""

    def response(self):
        head = self.stream.peek(1)[:1]
        return self.stream.readline()[:-2] if head == b"-" else super().response()


@contextlib.contextmanager
def server(binary, path, workers, **environment):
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
            ],
            stdout=log,
            stderr=subprocess.STDOUT,
            env={**os.environ, **environment},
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
            status = process.wait(timeout=60)
            assert status == 0, (status, (path / "server.log").read_text())
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            raise


class Model:
    def __init__(self, client):
        self.client = client
        self.values = {}
        self.version = 0
        self.random = random.Random(1)

    @staticmethod
    def value(version):
        return (b"%016d" % version) * (VALUE_BYTES // 16)

    def store(self, keys):
        """Writes a new version of every key and returns how many were refused."""
        versions = range(self.version, self.version + len(keys))
        self.version += len(keys)
        refused = 0
        replies = self.client.batch(
            [[b"SET", key, self.value(v)] for key, v in zip(keys, versions)]
        )
        for key, version, reply in zip(keys, versions, replies):
            if reply == b"OK":
                self.values[key] = version
            else:
                assert b"disk space" in reply, reply
                refused += 1
        return refused

    def fill(self, limit):
        while len(self.values) < limit:
            first = len(self.values)
            if self.store([b"key:%d" % i for i in range(first, first + BATCH)]):
                return

    def delete(self, count, per_command=1):
        """Deletes random keys. None of the deletions may be refused."""
        keys = self.random.sample(sorted(self.values), count)
        commands = [
            [b"DEL", *keys[i : i + per_command]] for i in range(0, count, per_command)
        ]
        for first in range(0, len(commands), BATCH):
            batch = commands[first : first + BATCH]
            replies = self.client.batch(batch)
            assert replies == [b"%d" % (len(c) - 1) for c in batch], replies[:3]
        for key in keys:
            del self.values[key]

    def verify(self):
        assert self.client.batch([[b"DBSIZE"]]) == [b"%d" % len(self.values)]
        keys = sorted(self.values)
        for first in range(0, len(keys), BATCH):
            batch = keys[first : first + BATCH]
            replies = self.client.batch([[b"GET", key] for key in batch])
            for key, reply in zip(batch, replies):
                assert reply == self.value(self.values[key]), key


def scenario(binary, workers, live_share):
    foreground_bytes = (BLOCKS - RESERVE - 1) * BLOCK
    with tempfile.TemporaryDirectory(prefix="lavik-full-device-") as directory:
        path = Path(directory)
        with (path / "data").open("wb") as disk:
            disk.truncate(BLOCKS * BLOCK)
        with server(binary, path, workers) as client:
            model = Model(client)
            if live_share is None:
                # Only live data: nothing can be compacted before a deletion.
                model.fill(1 << 40)
            else:
                # Blocks that are more than half live must be compacted before
                # a write is refused.
                model.fill(int(foreground_bytes * live_share / RECORD_BYTES))
                for _ in range(3 * len(model.values) // BATCH):
                    keys = model.random.choices(sorted(model.values), k=BATCH)
                    assert model.store(keys) == 0, "refused with garbage left"
            total = len(model.values)
            assert total > 1000, total
            # Clients that go on writing must not use up what deletions need.
            for _ in range(20):
                model.delete(total // 100)
                model.store([b"other:%d" % i for i in range(BATCH)])
            model.delete(total // 100 * 10, per_command=20)
            deadline = time.monotonic() + 30
            while model.store([b"new:%d" % i for i in range(BATCH)]):
                assert time.monotonic() < deadline, "deletions made no room"
                time.sleep(0.1)
            model.verify()
        with server(binary, path, workers) as client:
            model.client = client
            model.verify()


def large_device(binary):
    """The reserve of a large device has more blocks than one activation batch."""
    with tempfile.TemporaryDirectory(prefix="lavik-large-device-") as directory:
        path = Path(directory)
        with (path / "data").open("wb") as disk:
            disk.truncate(2 << 40)
        model = Model(None)
        # The second server starts with the blocks that the first one activated.
        for _ in range(2):
            with server(binary, path, workers=2) as client:
                model.client = client
                for _ in range(4):
                    first = len(model.values)
                    keys = [b"key:%d" % i for i in range(first, first + BATCH)]
                    assert model.store(keys) == 0, "refused on an empty device"
                    info = client.batch([[b"INFO", b"stats"]])[0]
                    limit = re.search(rb"defrag_live_limit_permille:(\d+)", info)
                    assert limit[1] == b"500", limit[0]
                model.verify()
        used = (path / "data").stat().st_blocks * 512
        assert used < 1 << 30, f"{used} bytes used, the file is not sparse any more"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("server")
    binary = parser.parse_args().server
    scenario(binary, workers=1, live_share=None)
    scenario(binary, workers=2, live_share=0.75)
    large_device(binary)


if __name__ == "__main__":
    main()
