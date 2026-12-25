#!/usr/bin/env python3
# Copyright (C) 2026 EloqData Inc.
# SPDX-License-Identifier: Apache-2.0

"""Flip bits in the data file of a killed server and check what startup says."""

import argparse
import contextlib
import os
from pathlib import Path
import re
import shutil
import signal
import struct
import subprocess
import tempfile
import time

from defrag_payload_e2e import Client, free_ports

BLOCK = 8 << 20
SLOT = 4096
RECORD_KEY = 72  # Fixed header of a record without expiry and transaction.


def command(client, *args):
    return client.batch([[str(a).encode() for a in args]])[0]


def wait_for(predicate, description, timeout=60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.01)
    raise AssertionError(description)


@contextlib.contextmanager
def server(binary, path, *options, stop=signal.SIGKILL, faults={}):
    """Yields a client, or None if the server refused to start."""
    port, metrics = free_ports()
    log_path = path.with_suffix(".log")
    with log_path.open("w") as log:
        process = subprocess.Popen(
            [
                binary,
                "--bind=127.0.0.1",
                f"--port={port}",
                f"--metrics-port={metrics}",
                "--threads=1",
                "--no-pin-workers",
                "--max-memory=1G",
                f"--data-file={path}",
                "--defrag-paused",
                "--logtostderr",
                f"--log-dir={path.parent / 'logs'}",
                *options,
            ],
            stdout=log,
            stderr=subprocess.STDOUT,
            env={**os.environ, **faults},
        )
    client = None

    def connected():
        nonlocal client
        if process.poll() is not None:
            return True
        try:
            client = Client(port)
        except OSError:
            return False
        return command(client, "PING") == b"PONG"

    try:
        wait_for(connected, "server startup")
        if client is None:
            assert process.returncode == 1, log_path.read_text()[-4000:]
        yield client
    finally:
        if client:
            client.close()
        if process.poll() is None:
            process.send_signal(stop)
        process.wait(timeout=60)


def flushed(client):
    def clean():
        info = command(client, "INFO", "STATS")
        pending = re.search(rb"storage_durability_pending:(\d+)", info)
        return pending.group(1) == b"0"

    wait_for(clean, "writes did not reach the disk")


def warnings(path):
    lines = path.with_suffix(".log").read_text().splitlines()
    return [line for line in lines if "recovery: the " in line]


def build(
    binary,
    path,
    *options,
    last=("DEL", "deleted"),
    size=96 << 20,
    stop=signal.SIGKILL,
):
    with path.open("wb") as disk:
        disk.truncate(size)
    with server(binary, path, *options, stop=stop) as client:
        # Separate flushes, so that every step has its own block header.
        command(client, "SET", "deleted", "old")
        command(client, "SET", "renamed", "value")
        flushed(client)
        command(client, "SET", "other", "value")
        flushed(client)
        command(client, *last)
        flushed(client)
    return path.read_bytes()


def record(image, key):
    # The blocks of a checkpoint can hold the key too, but not as a record.
    at = image.index(key) - RECORD_KEY
    while image[at : at + 8] != b"LVREC001":
        at = image.index(key, at + RECORD_KEY + 1) - RECORD_KEY
    assert at % 8 == 0, at
    return at


def slots(image, key):
    """Offsets of the header slots of the block with key, the newest first."""
    block = record(image, key) // BLOCK * BLOCK
    return sorted(
        (block, block + SLOT),
        key=lambda at: struct.unpack_from("<QIIIIIIQI", image, at + 8)[8],
        reverse=True,
    )


def flip(path, image, *offsets):
    changed = bytearray(image)
    for offset in offsets:
        changed[offset] ^= 1
    path.write_bytes(changed)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("binary", type=Path)
    binary = str(parser.parse_args().binary.resolve())
    with tempfile.TemporaryDirectory(
        prefix="lavik-damage-", dir=os.environ.get("LAVIK_TEST_DATA_DIR")
    ) as name:
        path = Path(name) / "data"
        for stop in (signal.SIGTERM, signal.SIGKILL):
            image = build(binary, path, stop=stop)
            with server(binary, path) as client:
                assert command(client, "GET", "renamed") == b"value"
                assert command(client, "GET", "deleted") is None
            assert not warnings(path), warnings(path)

        # The newest block header. The DEL behind the older one is left out.
        newest, older = slots(image, b"renamed")
        flip(path, image, newest + 40)
        with server(binary, path) as client:
            assert command(client, "GET", "deleted") == b"old"
        (line,) = warnings(path)
        assert "newest header" in line and str(newest // BLOCK * BLOCK) in line

        # Only the message needs the page behind the older one. If the page
        # cannot be read, the server starts and says that writes can be missing.
        fault = "LAVIK_FAIL_RECOVERY_TAIL_READ"
        if fault.encode() in Path(binary).read_bytes():
            flip(path, image, newest + 40)
            with server(binary, path, faults={fault: "1"}) as client:
                assert client is not None, path.with_suffix(".log").read_text()[-4000:]
                assert command(client, "GET", "deleted") == b"old"
            (line,) = warnings(path)
            assert "cannot be read" in line and "writes can be missing" in line, line

        # The older header is not needed.
        flip(path, image, older + 40)
        with server(binary, path) as client:
            assert command(client, "GET", "deleted") is None
        assert not warnings(path), warnings(path)

        # A checkpoint has all keys, but reads and a later start without one need
        # the header.
        for last in (("DEL", "deleted"), ("SET", "tail", "value")):
            image = build(
                binary,
                path,
                "--shutdown-checkpoint",
                last=last,
                size=512 << 20,
                stop=signal.SIGTERM,
            )
            newest, _ = slots(image, b"renamed")
            flip(path, image, newest + 40)
            with server(binary, path, "--shutdown-checkpoint") as client:
                log = path.with_suffix(".log").read_text()
                assert "loaded shutdown checkpoint" in log, log[-4000:]
                deleted = None if last[0] == "DEL" else b"old"
                assert command(client, "GET", "deleted") == deleted
                assert command(client, "GET", "other") == b"value"
            (line,) = warnings(path)
            assert "newest header" in line and "checkpoint" in line, line

        image = build(binary, path)
        newest, older = slots(image, b"renamed")
        flip(path, image, newest + 40, older + 40)
        with server(binary, path) as client:
            assert command(client, "DBSIZE") == b"0"
        (line,) = warnings(path)
        assert "no valid header" in line, line

        # With CRCs, a damaged key still stops the start.
        image = build(binary, path, "--record-crc")
        flip(path, image, record(image, b"renamed") + RECORD_KEY)
        with server(binary, path) as client:
            assert client is None
        log = path.with_suffix(".log").read_text()
        assert "invalid or corrupt committed record header" in log, log[-4000:]
        shutil.rmtree(Path(name) / "logs", ignore_errors=True)
    print("recovery damage e2e passed")


if __name__ == "__main__":
    main()
