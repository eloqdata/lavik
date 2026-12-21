#!/usr/bin/env python3
# Copyright (C) 2026 EloqData Inc.
# SPDX-License-Identifier: Apache-2.0
"""Resident String bytes follow logical publications but never survive restart."""

import os
import socket
import sys
import tempfile
import time
from pathlib import Path

import defrag_payload_e2e as support
from redis_follower_smoke import process
from remote_get_e2e import CollectionClient, RedisError, drain
from replication_observability_e2e import info, wait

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
    assert memory(client)[b"pinned_memory_bytes"] == b"0"
    # Cross the grouped boundary in both directions with nearly equal sizes
    # so spare allocator capacity alone would allow reusing the wrong layout.
    for size in (
        *range(1, 9),
        7,
        0,
        255,
        256,
        8191,
        8192,
        8191,
        65537,
        1024 * 1024,
        7,
        128,
    ):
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
        if size <= 7:
            assert counts[b"pinned_memory_bytes"] == b"0", counts
        else:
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


def transactions(client):
    key = b"tx"
    check(client, [b"SET", key, b"9"], b"OK")
    check(client, [b"WATCH", key], b"OK")
    check(client, [PIN, key], 1)
    assert client.batch([[b"MULTI"], [b"INCR", key], [b"GET", key], [b"EXEC"]])[-1] == [
        10,
        b"10",
    ]
    check(client, [b"SET", key, b"12345678", b"GET"], b"10")
    check(client, [b"SET", key, b"next", b"GET"], b"12345678")
    check(client, [QUERY, key], 1)
    check(client, [b"SELECT", b"1"], b"OK")
    check(client, [QUERY, key], 0)
    check(client, [b"SELECT", b"0"], b"OK")
    check(client, [QUERY, key], 1)
    error = client.batch([[b"MULTI"], [UNPIN, key], [b"EXEC"]])[-1]
    assert isinstance(error[0], RedisError), error
    check(client, [QUERY, key], 1)
    check(client, [b"DEL", key], 1)


def rollback(client):
    key = b"encode-failure"
    check(client, [b"SET", key, b"original"], b"OK")
    check(client, [PIN, key], 1)
    assert isinstance(client.batch([[b"SETRANGE", key, b"1", b"edit"]])[0], RedisError)
    check(client, [QUERY, key], 1)
    check(client, [b"GET", key], b"original")
    check(client, [UNPIN, key], 1)
    check(client, [b"GET", key], b"original")

    key = b"original{undo}"
    # Both direct undo and the compensating append in a script must restore
    # the original representation even after crossing the inline boundary.
    for value, replacement in (
        (b"a" * 65536, b"replacement"),
        (b"1234567", b"12345678"),
        (b"12345678", b""),
        (b"", b"1234567"),
    ):
        check(client, [b"SET", key, value], b"OK")
        check(client, [PIN, key], 1)
        failed = [b"MSET", key, replacement, b"fail{undo}", b"x"]
        assert isinstance(client.batch([failed])[0], RedisError)
        check(client, [QUERY, key], 1)
        check(client, [b"GET", key], value)
        script = b"redis.pcall('MSET',KEYS[1],ARGV[1],KEYS[2],'x'); return 1"
        check(client, [b"EVAL", script, b"2", key, b"fail{undo}", replacement], 1)
        check(client, [QUERY, key], 1)
        check(client, [b"GET", key], value)
        check(client, [UNPIN, key], 1)
        check(client, [b"GET", key], value)


def segments(client):
    key = b"segments"
    for size in (3, 7, 10, 8192, 8193, 65536):
        value = b"x" * size
        check(client, [b"SET", key, value], b"OK")
        check(client, [PIN, key], 1)
        check(client, [b"GETBIT", key, b"0"], 0)
        check(client, [b"SETBIT", key, b"0", b"1"], 0)
        check(client, [b"GETBIT", key, b"0"], 1)
        value = b"\xf8" + value[1:]
        check(client, [b"APPEND", key, b"tail"], size + 4)
        value += b"tail"
        check(client, [b"SETRANGE", key, b"8191", b"abc"], max(8194, len(value)))
        value = value[:8191].ljust(8191, b"\0") + b"abc" + value[8194:]
        check(client, [b"GETRANGE", key, b"8190", b"8195"], value[8190:8196])
        check(client, [b"SETRANGE", key, b"99999", b"z"], 100000)
        value = value.ljust(99999, b"\0") + b"z"
        check(client, [b"GET", key], value)
        check(client, [QUERY, key], 1)
        check(client, [UNPIN, key], 1)
        check(client, [b"GET", key], value)
    check(client, [b"DEL", key], 1)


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


def replication(binary, root):
    with process(binary, root / "source", "source") as (source, port, _):
        for key in ["key", "pinned"]:
            assert source.call("SET", key, "x" * 60000) == "OK"
        assert source.call("LAVIK.PIN", "pinned") == 1
        with process(binary, root / "target", "target", workers=1) as (target, _, _):
            assert target.call("READONLY") == "OK"
            assert target.call("LAVIK.REPLICAOF", "127.0.0.1", port) == "OK"
            wait(
                "fullsync",
                lambda: info(target).get("lavik_replication_last_full_result")
                == "success",
            )
            assert target.call("GET", "pinned") == "x" * 60000
            assert target.call("LAVIK.ISPINNED", "pinned") == 0
            assert target.call("LAVIK.PIN", "key") == 1
            assert source.call("LAVIK.ISPINNED", "key") == 0
            assert source.call("SETRANGE", "key", 8191, "12345") == 60000
            wait(
                "replicated partial write",
                lambda: target.call("GETRANGE", "key", 8191, 8195) == "12345",
            )
            assert target.call("LAVIK.ISPINNED", "key") == 1
            assert source.call("SET", "key", "ok") == "OK"
            wait("replicated overwrite", lambda: target.call("GET", "key") == "ok")
            assert target.call("LAVIK.ISPINNED", "key") == 1
            assert source.call("DEL", "key") == 1
            wait("replicated delete", lambda: target.call("LAVIK.ISPINNED", "key") == 0)


def main():
    support.BINARY = str(Path(sys.argv[1]).resolve())
    faults = "--faults" in sys.argv
    if faults:
        os.environ["LAVIK_FAIL_TX_WRITE"] = "fail{undo}"
        os.environ["LAVIK_FAIL_INLINE_COMPACT_ENCODE_KEY"] = "encode-failure"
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
                transactions(client)
                if faults:
                    rollback(client)
                segments(client)
                check_in_flight(client)
                check(client, [b"SET", b"tiny", b"\0" * 7], b"OK")
                check(client, [PIN, b"tiny"], 1)
                check(client, [b"SET", key, value], b"OK")
                check(client, [PIN, key], 1)
                drain(admin)
            finally:
                client.close()
        # First restart uses record replay. Leave another pin live through
        # a clean shutdown and verify the checkpoint path independently.
        with support.server(2, checkpoint=True) as (admin, _):
            check(admin, [QUERY, b"tiny"], b"0")
            check(admin, [b"GET", b"tiny"], b"\0" * 7)
            check(admin, [PIN, b"tiny"], b"1")
            check(admin, [QUERY, key], b"0")
            check(admin, [b"GET", key], value)
            check(admin, [PIN, key], b"1")
        with support.server(2, checkpoint=True) as (admin, _):
            check(admin, [QUERY, b"tiny"], b"0")
            check(admin, [b"GET", b"tiny"], b"\0" * 7)
            check(admin, [PIN, b"tiny"], b"1")
            check(admin, [QUERY, key], b"0")
            check(admin, [b"GET", key], value)
            check(admin, [PIN, key], b"1")
            check(admin, [b"GET", key], value)
        replication(support.BINARY, support.WORKDIR)


if __name__ == "__main__":
    main()
