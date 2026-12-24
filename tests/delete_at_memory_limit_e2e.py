#!/usr/bin/env python3
# Copyright (C) 2026 EloqData Inc.
# SPDX-License-Identifier: Apache-2.0

"""Deletions still work when a worker has used up its memory share."""

import argparse
import contextlib
from pathlib import Path
import signal
import subprocess
import tempfile
import time

from defrag_payload_e2e import Client, free_ports

BATCH = 50


class CountingClient(Client):
    """Returns error replies instead of failing on them."""

    def pipeline(self, commands):
        self.socket.sendall(
            b"".join(
                b"*%d\r\n" % len(args)
                + b"".join(b"$%d\r\n%s\r\n" % (len(arg), arg) for arg in args)
                for args in commands
            )
        )
        return [self.stream.readline()[:-2] for _ in commands]


@contextlib.contextmanager
def server(binary, path):
    port, metrics = free_ports()
    with (path / "data").open("wb") as disk:
        disk.truncate(4 * 1024 * 1024 * 1024)
    with (path / "server.log").open("w") as log:
        process = subprocess.Popen(
            [
                binary,
                "--bind=127.0.0.1",
                f"--port={port}",
                f"--metrics-port={metrics}",
                "--threads=2",
                "--no-pin-workers",
                "--max-memory=320M",
                f"--data-file={path / 'data'}",
                # Its rounds would hide a deletion that is refused at first.
                "--tomb-raider-interval-ms=0",
                "--no-shutdown-checkpoint",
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


def fill(client, value, *options):
    """Writes until both workers refuse, and returns the stored keys."""
    stored, first, refused = [], 0, 0
    while refused < 5:
        keys = [b"key:%d" % i for i in range(first, first + BATCH)]
        replies = client.pipeline([[b"SET", key, value, *options] for key in keys])
        for key, reply in zip(keys, replies):
            assert reply == b"+OK" or reply.startswith(b"-OOM"), reply
            if reply == b"+OK":
                stored.append(key)
        first += BATCH
        refused = refused + 1 if b"+OK" not in replies else 0
    return stored


def verify(binary, value, *options, per_command):
    with tempfile.TemporaryDirectory(prefix="lavik-delete-oom-") as directory:
        with server(binary, Path(directory)) as client:
            keys = fill(client, value, *options)
            assert len(keys) > 2 * per_command, len(keys)
            for first in range(0, len(keys), per_command):
                batch = keys[first : first + per_command]
                reply = client.pipeline([[b"DEL", *batch]])[0]
                assert reply == b":%d" % len(batch), (first, len(keys), reply)
            assert client.pipeline([[b"DBSIZE"]]) == [b":0"]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("server")
    binary = parser.parse_args().server
    # Large values need a list of their records until the command commits.
    verify(binary, b"v" * 16000, per_command=500)
    # The tombstone of a key with a TTL needs an index entry of another size.
    verify(binary, b"v", b"EX", b"86400", per_command=500)


if __name__ == "__main__":
    main()
