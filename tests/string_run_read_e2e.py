#!/usr/bin/env python3
# Copyright (C) 2026 EloqData Inc.
# SPDX-License-Identifier: Apache-2.0
"""Whole reads of grouped Strings: exact bytes, few device reads, and races."""

import argparse
from pathlib import Path
import random
import struct
import tempfile
import threading
import time

import defrag_payload_e2e as support
from remote_get_e2e import drain, stats

SEGMENT = 8 * 1024
KIB, MIB = 1024, 1024 * 1024
SIZES = (
    SEGMENT + 1,
    15 * SEGMENT,
    64 * KIB + 1,
    16 * SEGMENT + 1,
    MIB - 1,
    MIB,
    MIB + 1,
    4 * MIB + 256 * KIB,
)


def segments(size):
    return -(-size // SEGMENT)


def versioned(key, version, size):
    head = struct.pack("<II", key, version)
    return head + random.Random(key << 32 | version).randbytes(size - len(head))


def counters(client):
    values = stats(client)
    return {
        name: int(values[b"storage_" + name.encode()])
        for name in ("read_flight_leaders", "string_run_reads", "string_run_fallbacks")
    }


def settle(workers, expected):
    """Leaves every value on disk, with no relocation left for later servers.

    Startup copies the records of committed transactions, large SETs included,
    out of their transaction blocks. Values stay readable meanwhile.
    """
    with support.server(workers) as (client, _):
        read_all(client, expected)
        deadline = time.monotonic() + 60
        while True:
            values = stats(client)
            if (
                values[b"tx_cleaner_rounds"] != b"0"
                and values[b"tx_cleaner_running"] == b"0"
                and values[b"tx_backlog_bytes_total"] == b"0"
            ):
                break
            assert time.monotonic() < deadline, "transaction cleaner did not finish"
            time.sleep(0.05)
        read_all(client, expected)
        drain(client)


def read_all(client, expected):
    """Checks every value and returns the counter growth."""
    before = counters(client)
    for key, value in expected.items():
        actual = client.batch([[b"GET", key]])[0]
        assert actual == value, (key, len(value), actual and len(actual))
    after = counters(client)
    return {name: after[name] - before[name] for name in after}


def adjacent_values(workers):
    expected = {
        b"plain:%d" % size: random.Random(size).randbytes(size) for size in SIZES
    }
    # A key this long is stored apart from the records that belong to it.
    expected[b"long:" + b"k" * 3000] = random.Random(1).randbytes(MIB)
    with support.server(workers) as (client, _):
        for key, value in expected.items():
            assert client.batch([[b"SET", key, value]]) == [b"OK"]
        # Still in write buffers, at least in part.
        read_all(client, expected)
        drain(client)
    settle(workers, expected)
    with support.server(workers, paused=True) as (client, _):
        growth = read_all(client, expected)
        total = sum(segments(len(value)) for value in expected.values())
        print("adjacent:", total, "segments,", growth)
        assert growth["string_run_fallbacks"] == 0, growth
        # Fifteen segments fit a run. Flush boundaries, block ends and the tail
        # of each value may split runs, but not anywhere near one per segment.
        assert growth["read_flight_leaders"] <= total // 5, (total, growth)
        assert growth["string_run_reads"] <= growth["read_flight_leaders"], growth
    return expected


def edited_values(workers, expected):
    rng = random.Random(7)
    with support.server(workers) as (client, _):
        for key, value in list(expected.items()):
            value = bytearray(value)
            for _ in range(4):
                offset = rng.randrange(len(value))
                patch = rng.randbytes(rng.choice((1, 100, SEGMENT, 3 * SEGMENT + 5)))
                end = offset + len(patch)
                if end > len(value):
                    value.extend(bytes(end - len(value)))
                value[offset:end] = patch
                reply = client.batch([[b"SETRANGE", key, b"%d" % offset, patch]])
                assert reply == [b"%d" % len(value)], reply
            tail = rng.randbytes(SEGMENT + 3)
            value.extend(tail)
            client.batch([[b"APPEND", key, tail]])
            expected[key] = bytes(value)
        read_all(client, expected)
        drain(client)
    settle(workers, expected)
    with support.server(workers, paused=True) as (client, _):
        growth = read_all(client, expected)
        total = sum(segments(len(value)) for value in expected.values())
        print("edited:", total, "segments,", growth)
        assert growth["string_run_fallbacks"] == 0, growth
        assert growth["read_flight_leaders"] <= total // 2, (total, growth)


def concurrent_changes(workers, seconds):
    """Readers must see one whole version while values move or disappear."""
    keys, size = 6, MIB + 77
    names = [b"race:%d" % key for key in range(keys)]
    errors = []
    replies = [0]
    with support.server(workers) as (admin, _):
        port = admin.socket.getpeername()[1]
        for key, name in enumerate(names):
            admin.batch([[b"SET", name, versioned(key, 0, size)]])
        stop = threading.Event()

        def guarded(body, *args):
            client = support.Client(port)
            try:
                while not stop.is_set():
                    body(client, *args)
            except BaseException as error:  # Reported by the main thread.
                errors.append(repr(error)[:400])
                stop.set()
            finally:
                client.close()

        def write(client, rng, versions):
            key = rng.randrange(keys)
            if rng.random() < 0.1:
                client.batch([[b"DEL", names[key]]])
            version = next(versions)
            client.batch([[b"SET", names[key], versioned(key, version, size)]])

        def read(client, rng):
            key = rng.randrange(keys)
            value = client.batch([[b"GET", names[key]]])[0]
            if value is None:
                return
            owner, version = struct.unpack("<II", value[:8])
            assert owner == key and value == versioned(key, version, size), (
                key,
                owner,
                version,
                len(value),
            )
            replies[0] += 1

        threads = [
            threading.Thread(
                target=guarded,
                args=(write, random.Random(i), iter(range(i + 1, 1 << 31, 2))),
            )
            for i in range(2)
        ] + [
            threading.Thread(target=guarded, args=(read, random.Random(100 + i)))
            for i in range(4)
        ]
        for thread in threads:
            thread.start()
        stop.wait(seconds)
        stop.set()
        for thread in threads:
            thread.join(60)
        assert not errors, errors
        growth = counters(admin)
        print("concurrent:", replies[0], "checked replies,", growth)
        assert replies[0] > 0 and growth["string_run_reads"] > 0, growth
        for _ in range(500):
            values = stats(admin)
            if (
                values[b"storage_read_flights_pending"] == b"0"
                and values[b"storage_shared_read_bytes"] == b"0"
            ):
                return
            time.sleep(0.01)
        raise AssertionError("a read outlived every request")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("binary")
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--seconds", type=float, default=5)
    args = parser.parse_args()
    support.BINARY = str(Path(args.binary).resolve())
    with tempfile.TemporaryDirectory(prefix="lavik-string-run-e2e-") as directory:
        support.WORKDIR = Path(directory)
        with (support.WORKDIR / "data").open("wb") as f:
            # Written, not sparse: on some file systems a direct read can fail
            # with EAGAIN while a neighbouring extent is being allocated, and a
            # background copy that hits this rejects writes until its retry.
            for _ in range(512):
                f.write(bytes(MIB))
        expected = adjacent_values(args.workers)
        edited_values(args.workers, expected)
        concurrent_changes(args.workers, args.seconds)
        # Another worker count moves keys away from the blocks they were
        # written in, so runs are read by a different worker than their key's.
        with support.server(args.workers + 1) as (client, _):
            read_all(client, expected)
    print("grouped String run reads passed")


if __name__ == "__main__":
    main()
