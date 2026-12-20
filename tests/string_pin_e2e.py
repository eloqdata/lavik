#!/usr/bin/env python3
# Copyright (C) 2026 EloqData Inc.
# SPDX-License-Identifier: Apache-2.0
"""Resident String bytes follow logical publications but never survive restart."""

import socket
import sys
import tempfile
import time
from pathlib import Path

import defrag_payload_e2e as support
from remote_get_e2e import CollectionClient, RedisError, drain

PIN = b"LAVIK.PIN"
UNPIN = b"LAVIK.UNPIN"
QUERY = b"LAVIK.ISPINNED"


def memory(client):
    return dict(
        line.split(b":", 1)
        for line in client.batch([[b"INFO", b"memory"]])[0].splitlines()
        if b":" in line
    )


def check(client, args, expected):
    actual = client.batch([args])[0]
    assert actual == expected, (args[0], str(actual)[:100], str(expected)[:100])


def exercise(client):
    key = b"key\x00"
    check(client, [PIN, key], 0)
    check(client, [b"HSET", key, b"f", b"v"], 1)
    err = client.batch([[PIN, key]])[0]
    assert isinstance(err, RedisError) and err.startswith(b"WRONGTYPE"), err
    check(client, [UNPIN, key], 0)
    check(client, [QUERY, key], 0)
    assert isinstance(client.batch([[PIN, key, b"PERSIST"]])[0], RedisError)
    check(client, [b"SET", key, b""], b"OK")
    check(client, [PIN, key], 1)
    check(client, [PIN, key], 0)
    check(client, [b"GET", key], b"")
    for size in (1, 255, 256, 8192, 65537, 1024 * 1024, 128):
        value = (b"a\x00cd" * ((size + 3) // 4))[:size]
        check(client, [b"SET", key, value], b"OK")
        check(client, [QUERY, key], 1)
        check(client, [b"PEXPIRE", key, b"60000"], 1)
        check(client, [QUERY, key], 1)
        check(client, [b"GET", key], value)
        check(client, [b"MGET", key, b"missing", key], [value, None, value])
        check(client, [b"PERSIST", key], 1)
        check(client, [QUERY, key], 1)
        counts = memory(client)
        assert counts[b"pinned_keys"] == b"1", counts
        assert int(counts[b"pinned_memory_bytes"]) >= size
    check(client, [UNPIN, key], 1)
    check(client, [UNPIN, key], 0)
    check(client, [b"GET", key], value)
    check(client, [PIN, key], 1)
    check(client, [b"DEL", key], 1)
    check(client, [QUERY, key], 0)
    check(client, [b"SET", key, b"new"], b"OK")
    check(client, [QUERY, key], 0)
    check(client, [PIN, key], 1)
    check(client, [b"PEXPIRE", key, b"10"], 1)
    time.sleep(0.03)
    check(client, [QUERY, key], 0)
    check(client, [b"GET", key], None)
    check(client, [b"SET", key, b"later"], b"OK")
    check(client, [QUERY, key], 0)
    long_key = b"x" * 3000
    check(client, [b"SET", long_key, b"long"], b"OK")
    check(client, [PIN, long_key], 1)
    check(client, [b"GET", long_key], b"long")
    check(client, [b"FLUSHDB"], b"OK")
    check(client, [QUERY, long_key], 0)
    for _ in range(200):
        counts = memory(client)
        if counts[b"pinned_memory_bytes"] == b"0":
            break
        time.sleep(0.01)
    assert counts[b"pinned_keys"] == counts[b"pinned_memory_bytes"] == b"0", counts


def check_in_flight(client):
    # A bulk header proves that GET has selected this version. A tiny receive
    # window keeps the old payload live while another connection overwrites it.
    key = b"slow"
    original = b"old!" * (1024 * 1024)
    check(client, [b"SET", key, original], b"OK")
    check(client, [PIN, key], 1)
    drain(client)
    with socket.socket() as slow:
        slow.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        slow.settimeout(30)
        slow.connect(client.socket.getpeername())
        with slow.makefile("rb") as stream:
            slow.sendall(b"*2\r\n$3\r\nGET\r\n$4\r\nslow\r\n")
            assert stream.readline() == b"$4194304\r\n"
            check(client, [b"SETRANGE", key, b"0", b"new!"], len(original))
            check(client, [b"GETRANGE", key, b"0", b"3"], b"new!")
            check(client, [UNPIN, key], 1)
            check(client, [b"DEL", key], 1)
            slow.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024 * 1024)
            assert stream.read(len(original)) == original
            assert stream.read(2) == b"\r\n"


def main():
    support.BINARY = str(Path(sys.argv[1]).resolve())
    with tempfile.TemporaryDirectory(prefix="lavik-pin-") as directory:
        support.WORKDIR = Path(directory)
        with (support.WORKDIR / "data").open("wb") as file:
            file.truncate(1024 * 1024 * 1024)
        value = b"durable\x00" * 8192
        key = b"restart"
        with support.server(2) as (admin, _):
            client = CollectionClient(admin.socket.getpeername()[1])
            try:
                exercise(client)
                check_in_flight(client)
                check(client, [b"SET", key, value], b"OK")
                check(client, [PIN, key], 1)
                drain(admin)
            finally:
                client.close()
        with support.server(2) as (admin, _):
            check(admin, [QUERY, key], b"0")
            check(admin, [b"GET", key], value)
            check(admin, [PIN, key], b"1")
            check(admin, [b"GET", key], value)


if __name__ == "__main__":
    main()
