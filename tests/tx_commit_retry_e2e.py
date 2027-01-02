#!/usr/bin/env python3
# Copyright (C) 2026 EloqData Inc.
# SPDX-License-Identifier: Apache-2.0

"""Keep acknowledged transactions when commit records meet a full device."""

import argparse
import contextlib
import os
from pathlib import Path
import re
import signal
import subprocess
import tempfile
import time
import urllib.request

from defrag_payload_e2e import Client, free_ports


def command(client, *args):
    return client.batch(
        [[str(a).encode() if not isinstance(a, bytes) else a for a in args]]
    )[0]


def stats(client):
    return dict(
        line.split(b":", 1)
        for line in command(client, "INFO", "STATS").splitlines()
        if b":" in line
    )


def wait_for(predicate, description, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.01)
    raise AssertionError(description)


def drain(client):
    def complete():
        values = stats(client)
        assert values.get(b"storage_durability_failed", b"0") == b"0", values
        return values[b"storage_durability_pending"] == b"0"

    wait_for(complete, "durability did not complete")


@contextlib.contextmanager
def server(binary, path, *, checkpoint, workers=1, environment=None):
    port, metrics = free_ports()
    args = [
        binary,
        "--bind=127.0.0.1",
        f"--port={port}",
        f"--metrics-port={metrics}",
        f"--threads={workers}",
        "--no-pin-workers",
        "--max-memory=2G",
        f"--data-file={path / 'data'}",
        "--defrag-paused",
        "--logtostderr",
        f"--log-dir={path / 'logs'}",
    ]
    if not checkpoint:
        args.append("--no-shutdown-checkpoint")
    with (path / "server.log").open("a") as log:
        process = subprocess.Popen(
            args,
            stdout=log,
            stderr=subprocess.STDOUT,
            env=os.environ | (environment or {}),
        )
    client = None
    try:

        def connect():
            nonlocal client
            assert process.poll() is None, (path / "server.log").read_text()
            try:
                client = Client(port)
                return command(client, "PING") == b"PONG"
            except OSError:
                return False

        wait_for(connect, "server startup", 60)
        yield client, process
    finally:
        if client:
            client.close()
        if process.poll() is None:
            process.send_signal(signal.SIGTERM)
            try:
                process.wait(timeout=30)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
                raise


def natural(binary, path, kind, checkpoint, shutdown=False):
    path.mkdir()
    with (path / "data").open("wb") as disk:
        disk.truncate(96 * 1024 * 1024)
    # One ordinary block plus two transaction blocks take all space but the
    # protected reserve. The values fill both transaction blocks up to the room
    # for commit records, so the decision must fit there.
    keys = [f"k{i:07d}".encode() for i in range(3836)]
    value = b"x" * 4008
    with server(binary, path, checkpoint=checkpoint) as (client, process):
        assert command(client, "SELECT", 1) == b"OK"
        assert command(client, "SET", "filler", "ordinary") == b"OK"
        drain(client)
        assert command(client, "SELECT", 0) == b"OK"

        def mset(keys):
            try:
                return command(
                    client, "MSET", *(part for key in keys for part in (key, value))
                )
            except AssertionError as error:
                assert b"out of disk space" in error.args[0], error.args[0]
                return b"refused"

        if shutdown:
            # Values that would leave no room for their own decision are refused
            # instead of acknowledged and lost.
            more = [f"m{i:07d}".encode() for i in range(4092)]
            assert mset(more) == b"refused"
            wait_for(lambda: mset(keys) == b"OK", "refused values keep their space")
        elif kind == "mset":
            assert mset(keys) == b"OK"
        elif kind == "exec":
            assert command(client, "MULTI") == b"OK"
            assert client.batch([[b"SET", key, value] for key in keys]) == [
                b"QUEUED"
            ] * len(keys)
            assert command(client, "EXEC") == [b"OK"] * len(keys)
        else:
            assert (
                command(
                    client,
                    "EVAL",
                    "for i=1,#KEYS do redis.call('SET',KEYS[i],ARGV[1]) end; return 'OK'",
                    len(keys),
                    *keys,
                    value,
                )
                == b"OK"
            )
        if shutdown:
            process.send_signal(signal.SIGTERM)
            assert process.wait(timeout=30) == 0, "shutdown abandoned a commit"
        else:
            drain(client)
            assert stats(client)[b"storage_tx_commits_pending"] == b"0"
            assert command(client, "GET", keys[0]) == value
        log = (path / "server.log").read_text()
        assert "commit append failed" not in log
    assert process.returncode == 0, (path / "server.log").read_text()
    with server(binary, path, checkpoint=checkpoint) as (client, process):
        assert command(client, "DBSIZE") == b"3836"
        assert command(client, "GET", keys[0]) == value
        assert command(client, "GET", keys[-1]) == value
    assert process.returncode == 0


def joined(binary, path):
    """Ordinary writes to keys of a pending transaction leave it its room."""
    path.mkdir()
    with (path / "data").open("wb") as disk:
        disk.truncate(96 * 1024 * 1024)
    base = path / "commit"
    pause = Path(str(base) + ".pause")
    # As in natural(): the values leave only the room for commit records.
    keys = [f"k{i:07d}".encode() for i in range(3836)]
    value = b"x" * 4008
    with server(
        binary,
        path,
        checkpoint=False,
        environment={"LAVIK_TX_COMMIT_TEST_GATE": str(base)},
    ) as (client, process):
        assert command(client, "SELECT", 1) == b"OK"
        assert command(client, "SET", "filler", "ordinary") == b"OK"
        drain(client)
        assert command(client, "SELECT", 0) == b"OK"
        pause.touch()
        pairs = [part for key in keys for part in (key, value)]
        assert command(client, "MSET", *pairs) == b"OK"
        accepted = 0
        for key in keys[:16]:
            try:
                command(client, "SET", key, b"y" * 4008)
                accepted += 1
            except AssertionError as error:
                assert b"out of disk space" in error.args[0], error.args[0]
        # Rounding can leave space for a record in front of the room.
        assert accepted <= 2, f"{accepted} writes used the room for commit records"
        assert stats(client)[b"storage_tx_commits_pending"] == b"1"
        pause.unlink()
        drain(client)
        assert command(client, "GET", keys[16]) == value
    assert process.returncode == 0, (path / "server.log").read_text()
    with server(binary, path, checkpoint=False) as (client, process):
        assert command(client, "DBSIZE") == b"3836"
        assert command(client, "GET", keys[-1]) == value
    assert process.returncode == 0


def injected(binary, path, checkpoint, failure=None):
    path.mkdir()
    with (path / "data").open("wb") as disk:
        disk.truncate(256 * 1024 * 1024)
    base = path / "commit"
    pause = Path(str(base) + ".pause")
    fault = Path(
        str(base) + (".full" if failure in (None, "shutdown") else "." + failure)
    )
    pause.touch()
    fault.touch()
    environment = {
        "LAVIK_TX_COMMIT_TEST_GATE": str(base),
        "LAVIK_TX_COMMIT_TEST_TXID": "2",
    }
    with server(binary, path, checkpoint=checkpoint, environment=environment) as (
        client,
        process,
    ):
        for i in range(1, 4):
            assert command(client, "MSET", f"a{i}", "a", f"b{i}", "b") == b"OK"
        assert stats(client)[b"storage_tx_commits_pending"] == b"3"
        if failure == "shutdown":
            # Admission closes before the drain's first attempt. A succeeds,
            # B first encounters exhaustion during shutdown, and C is dropped.
            process.send_signal(signal.SIGTERM)
            assert process.wait(timeout=4) != 0
            log = (path / "server.log").read_text()
            assert log.count("tx commit test attempt txid=2") == 1
            assert "tx commit test attempt txid=3" not in log
            assert "all storage buffers durably flushed" not in log
            return
        pause.unlink()
        if failure is not None:
            wait_for(
                lambda: "runtime storage failure fenced request serving"
                in (path / "server.log").read_text(),
                "terminal commit error did not fence serving",
            )
            values = stats(client)
            assert values[b"storage_durability_failed"] == b"1"
            assert values[b"storage_tx_commits_pending"] == b"0"
            # Only a restart helps, so this must not look like a loading state.
            try:
                reply = command(client, "GET", "a")
            except AssertionError as error:
                refused = error.args[0]
            else:
                raise AssertionError(f"GET unexpectedly succeeded: {reply!r}")
            # The client raises AssertionError for both RESP errors and truncated lines.
            assert refused.startswith(b"-") and refused.endswith(b"\r\n"), refused
            assert b"stopped serving after a storage failure" in refused, refused
            assert b"restart" in refused, refused
            port = next(
                a.split("=", 1)[1]
                for a in process.args
                if a.startswith("--metrics-port=")
            )
            exported = urllib.request.urlopen(
                f"http://127.0.0.1:{port}/metrics", timeout=5
            ).read()
            assert b"lavik_storage_durability_failed 1\n" in exported
            process.send_signal(signal.SIGTERM)
            assert process.wait(timeout=4) != 0
            log = (path / "server.log").read_text()
            assert "tx commit test attempt txid=2" in log
            assert "all storage buffers durably flushed" not in log
            assert log.count("tx commit test attempt txid=2") == 1
            return
        wait_for(
            lambda: "tx commit test durable txid=1"
            in (path / "server.log").read_text(),
            "appended prefix did not flush before retry",
        )
        # These arrivals must join behind the failed cursor and its batch tail.
        for i in range(4, 6):
            assert command(client, "MSET", f"a{i}", "a", f"b{i}", "b") == b"OK"
        wait_for(
            lambda: int(stats(client)[b"tx_commit_retries"]) >= 3,
            "capacity error was not retried",
        )
        values = stats(client)
        assert values[b"storage_tx_commits_pending"] == b"4"
        assert values[b"tx_commit_queue_depth"] == b"2"
        assert values[b"tx_commit_batch_transactions"] == b"3"
        log = (path / "server.log").read_text()
        assert re.findall(r"tx commit test appended txid=(\d+)", log) == ["1"]
        ticks = [
            int(x)
            for x in re.findall(r"tx commit test attempt txid=2 tick_ns=(\d+)", log)
        ]
        assert all(b - a >= 90_000_000 for a, b in zip(ticks, ticks[1:])), ticks
        fault.unlink()
        drain(client)
        log = (path / "server.log").read_text()
        assert re.findall(r"tx commit test appended txid=(\d+)", log) == [
            "1",
            "2",
            "3",
            "4",
            "5",
        ]
        assert stats(client)[b"tx_commit_batch_transactions"] == b"5"
    assert process.returncode == 0
    with server(binary, path, checkpoint=checkpoint) as (client, process):
        assert command(client, "DBSIZE") == b"10"
    assert process.returncode == 0


def matrix_cases():
    large = b"x" * 32768
    members = [f"{i:04d}-".encode() + b"m" * 251 for i in range(128)]
    pairs = [p for i in range(128) for p in (f"f{i}", b"v" * 256)]
    scored = [p for i, member in enumerate(members) for p in (i, member)]
    sets = [("SADD", "s1", "a"), ("SADD", "s2", "b")]
    zsets = [("ZADD", "z1", 1, "a"), ("ZADD", "z2", 2, "b")]
    return {
        "string": ([], ("SET", "target", large), ("GET", "target"), large),
        "hash": ([], ("HSET", "target", *pairs), ("HLEN", "target"), b"128"),
        "set": ([], ("SADD", "target", *members), ("SCARD", "target"), b"128"),
        "list": ([], ("RPUSH", "target", *members), ("LLEN", "target"), b"128"),
        "zset": ([], ("ZADD", "target", *scored), ("ZCARD", "target"), b"128"),
        "stream": ([], ("XADD", "target", "1-0", "f", large), ("XLEN", "target"), b"1"),
        "ttl": (
            [("SET", "target", large)],
            ("EXPIRE", "target", 3600),
            ("STRLEN", "target"),
            b"32768",
        ),
        "smove": (
            sets,
            ("SMOVE", "s1", "target", "a"),
            ("SISMEMBER", "target", "a"),
            b"1",
        ),
        "sunionstore": (
            sets,
            ("SUNIONSTORE", "target", "s1", "s2"),
            ("SCARD", "target"),
            b"2",
        ),
        "sinterstore": (
            sets,
            ("SINTERSTORE", "s1", "s1", "s2"),
            ("EXISTS", "s1"),
            b"0",
        ),
        "sdiffstore": (sets, ("SDIFFSTORE", "s1", "s1", "s2"), ("SCARD", "s1"), b"1"),
        "zunionstore": (
            zsets,
            ("ZUNIONSTORE", "target", 2, "z1", "z2"),
            ("ZCARD", "target"),
            b"2",
        ),
        "zinterstore": (
            zsets,
            ("ZINTERSTORE", "z1", 2, "z1", "z2"),
            ("EXISTS", "z1"),
            b"0",
        ),
        "zdiffstore": (
            zsets,
            ("ZDIFFSTORE", "z1", 2, "z1", "z2"),
            ("ZCARD", "z1"),
            b"1",
        ),
        "zrangestore": (
            zsets,
            ("ZRANGESTORE", "z1", "z1", 0, -1),
            ("ZCARD", "z1"),
            b"1",
        ),
        "geo": (
            [("GEOADD", "geo", 13.3, 38.1, "place")],
            (
                "GEOSEARCHSTORE",
                "target",
                "geo",
                "FROMMEMBER",
                "place",
                "BYRADIUS",
                10,
                "km",
            ),
            ("ZCARD", "target"),
            b"1",
        ),
        "msetnx": (
            [],
            ("MSETNX", "target", "new", "other", "new"),
            ("GET", "target"),
            b"new",
        ),
        "copy": (
            [("SET", "source", "old")],
            ("COPY", "source", "target"),
            ("GET", "target"),
            b"old",
        ),
        "rename": (
            [("SET", "source", "old")],
            ("RENAME", "source", "target"),
            ("GET", "target"),
            b"old",
        ),
    }


def matrix(binary, path, workers, name, case):
    path.mkdir()
    with (path / "data").open("wb") as disk:
        disk.truncate(512 * 1024 * 1024)
    seed, mutation, query, expected = case
    base = path / "commit"
    fault = Path(str(base) + ".full")
    with server(
        binary,
        path,
        checkpoint=False,
        workers=workers,
        environment={"LAVIK_TX_COMMIT_TEST_GATE": str(base)},
    ) as (client, process):
        for args in seed:
            command(client, *args)
        drain(client)
        fault.touch()
        command(client, *mutation)
        wait_for(
            lambda: int(stats(client)[b"tx_commit_retries"]) >= 2,
            f"{name} bypassed the retry queue",
        )
        assert stats(client)[b"storage_durability_failed"] == b"0"
        fault.unlink()
        drain(client)
        assert command(client, *query) == expected
        if name == "ttl":
            assert int(command(client, "TTL", "target")) > 3500
    assert process.returncode == 0
    with server(binary, path, checkpoint=False, workers=workers) as (client, process):
        assert command(client, *query) == expected
        if name == "ttl":
            assert int(command(client, "TTL", "target")) > 3500
    assert process.returncode == 0


def superseded(binary, path, operation, checkpoint):
    path.mkdir()
    with (path / "data").open("wb") as disk:
        disk.truncate(256 * 1024 * 1024)
    base = path / "commit"
    fault = Path(str(base) + ".full")
    with server(
        binary,
        path,
        checkpoint=checkpoint,
        environment={"LAVIK_TX_COMMIT_TEST_GATE": str(base)},
    ) as (client, process):
        assert command(client, "SET", "target", "old") == b"OK"
        drain(client)
        fault.touch()
        assert command(client, "MSET", "target", "tentative", "other", "value") == b"OK"
        wait_for(lambda: int(stats(client)[b"tx_commit_retries"]) >= 1, "no retry")
        mutations = {
            "overwrite": ("SET", "target", "latest"),
            "delete": ("DEL", "target"),
            "expire": ("PEXPIRE", "target", 1),
            "flushdb": ("FLUSHDB",),
            "flushall": ("FLUSHALL",),
        }
        command(client, *mutations[operation])
        expected = b"latest" if operation == "overwrite" else None
        wait_for(
            lambda: command(client, "GET", "target") == expected,
            "superseding mutation invisible",
        )
        fault.unlink()
        drain(client)
        assert command(client, "GET", "target") == expected
    assert process.returncode == 0
    with server(binary, path, checkpoint=checkpoint) as (client, process):
        assert command(client, "GET", "target") == expected
        assert command(client, "GET", "other") == (
            None if operation.startswith("flush") else b"value"
        )
    assert process.returncode == 0


def borrowed_and_direct(binary, path, workers):
    path.mkdir()
    with (path / "data").open("wb") as disk:
        disk.truncate(512 * 1024 * 1024)
    base = path / "commit"
    fault = Path(str(base) + ".full")
    with server(
        binary,
        path,
        checkpoint=False,
        workers=workers,
        environment={"LAVIK_TX_COMMIT_TEST_GATE": str(base)},
    ) as (client, process):
        command(client, "SADD", "set-source", "member")
        command(client, "ZADD", "zset-source", 1, "member")
        command(client, "RPUSH", "list-source", 2, 1)
        drain(client)
        for lua in (False, True):
            before = int(stats(client)[b"tx_commit_batch_transactions"])
            fault.touch()
            if lua:
                command(
                    client,
                    "EVAL",
                    "redis.call('SUNIONSTORE',KEYS[1],KEYS[2]); return redis.call('ZRANGESTORE',KEYS[3],KEYS[4],0,-1)",
                    4,
                    "set-target-lua",
                    "set-source",
                    "zset-target-lua",
                    "zset-source",
                )
            else:
                command(client, "MULTI")
                command(client, "SUNIONSTORE", "set-target-exec", "set-source")
                command(client, "ZUNIONSTORE", "zset-target-exec", 1, "zset-source")
                assert command(client, "EXEC") == [b"1", b"1"]
            wait_for(
                lambda: int(stats(client)[b"storage_tx_commits_pending"]) == 1,
                "outer commit missing",
            )
            wait_for(
                lambda: "commit append failed" in (path / "server.log").read_text(),
                "outer commit did not reach capacity failure",
            )
            fault.unlink()
            drain(client)
            assert int(stats(client)[b"tx_commit_batch_transactions"]) == before + 1
        # These APIs await their commit, so failure still belongs to the
        # command's rollback path rather than the background retry queue.
        fault.touch()
        before = int(stats(client)[b"tx_commit_retries"])
        for args in (
            ("LMOVE", "list-source", "list-target", "LEFT", "RIGHT"),
            ("SORT", "list-source", "STORE", "sort-target"),
        ):
            try:
                command(client, *args)
            except AssertionError as error:
                assert "out of disk space" in str(error), error
            else:
                raise AssertionError(f"direct commit did not fail: {args}")
        fault.unlink()
        drain(client)
        assert int(stats(client)[b"tx_commit_retries"]) == before
        assert command(client, "LRANGE", "list-source", 0, -1) == [b"2", b"1"]
        assert command(client, "EXISTS", "list-target", "sort-target") == b"0"
    assert process.returncode == 0


def backpressure_shutdown(binary, path):
    path.mkdir()
    with (path / "data").open("wb") as disk:
        disk.truncate(256 * 1024 * 1024)
    base = path / "commit"
    Path(str(base) + ".full").touch()
    with server(
        binary,
        path,
        checkpoint=False,
        environment={"LAVIK_TX_COMMIT_TEST_GATE": str(base)},
    ) as (client, process):
        command(client, "MSET", "a", "a", "b", "b")
        wait_for(
            lambda: int(stats(client)[b"tx_commit_retries"]) >= 1,
            "head did not enter backoff",
        )
        # Leave replies unread: the request that crosses 4096 must be parked
        # in capacity waiting when SIGTERM begins draining accepted requests.
        parts = (b"MSET", b"a", b"a", b"b", b"b")
        wire = b"*5\r\n" + b"".join(b"$%d\r\n" % len(p) + p + b"\r\n" for p in parts)
        client.socket.sendall(wire * 4100)
        observer = Client(client.socket.getpeername()[1])
        try:
            wait_for(
                lambda: int(stats(observer)[b"tx_commit_backpressure_waits"]) > 0,
                "watermark never reached",
            )
            assert int(stats(observer)[b"tx_commit_queue_depth"]) >= 4096
            process.send_signal(signal.SIGTERM)
            assert process.wait(timeout=4) != 0
        finally:
            observer.close()


def slow_shutdown(binary, path):
    """A full queue on a slow disk keeps a normal stop waiting, not failing."""
    path.mkdir()
    with (path / "data").open("wb") as disk:
        disk.truncate(512 * 1024 * 1024)
    gate = path / "commit"
    slow = Path(str(gate) + ".slow")
    pause = Path(str(gate) + ".pause")
    environment = {"LAVIK_TX_COMMIT_TEST_GATE": str(gate)}
    count = 3000
    with server(binary, path, checkpoint=False, environment=environment) as (
        client,
        process,
    ):
        # The stop releases the queue, so all of it is left for the slow disk.
        slow.touch()
        pause.touch()
        replies = client.batch(
            [
                part
                for i in range(count)
                for part in ([b"MULTI"], [b"SET", b"k%d" % i, b"v"], [b"EXEC"])
            ]
        )
        assert replies[2::3] == [[b"OK"]] * count
        started = time.monotonic()
        process.send_signal(signal.SIGTERM)
        log = path / "server.log"
        assert process.wait(timeout=60) == 0, log.read_text()
        # Longer than the limit for a wait in which no commit finishes.
        assert time.monotonic() - started > 5
    slow.unlink()
    pause.unlink()
    with server(binary, path, checkpoint=False) as (client, _):
        assert command(client, "DBSIZE") == b"%d" % count


def buffered_shutdown(binary, path):
    """Full write buffers ahead of the first commit do not fail a normal stop."""
    path.mkdir()
    with (path / "data").open("wb") as disk:
        disk.truncate(512 * 1024 * 1024)
    gate = path / "commit"
    gates = [Path(f"{gate}.{name}") for name in ("pause", "flush-pause", "flush-slow")]
    environment = {"LAVIK_TX_COMMIT_TEST_GATE": str(gate)}
    # The ordinary records take more than 13 MiB. They must fit in two blocks,
    # because a writer that needs a third one waits for the flush of the first.
    records, transactions = 3400, 10
    value = b"x" * 4096
    with server(binary, path, checkpoint=False, environment=environment) as (
        client,
        process,
    ):
        # The stop releases the flushes and the queue. The flusher then needs at
        # least 13 slow writes of 1 MiB before it reaches the transaction block.
        for file in gates:
            file.touch()
        for first in range(0, records, 100):
            assert (
                client.batch(
                    [[b"SET", b"r%d" % i, value] for i in range(first, first + 100)]
                )
                == [b"OK"] * 100
            )
        replies = client.batch(
            [
                part
                for i in range(transactions)
                for part in ([b"MULTI"], [b"SET", b"k%d" % i, b"v"], [b"EXEC"])
            ]
        )
        assert replies[2::3] == [[b"OK"]] * transactions
        assert stats(client)[b"storage_tx_commits_pending"] == b"%d" % transactions
        started = time.monotonic()
        process.send_signal(signal.SIGTERM)
        assert process.wait(timeout=120) == 0, (path / "server.log").read_text()
        # Longer than the limit for a wait without any progress.
        assert time.monotonic() - started > 5
    for file in gates:
        file.unlink()
    with server(binary, path, checkpoint=False) as (client, _):
        assert command(client, "DBSIZE") == b"%d" % (records + transactions)


def waiting_shutdown(binary, path):
    """Grouped writes that wait for room in a full queue do not fail a stop."""
    path.mkdir()
    with (path / "data").open("wb") as disk:
        disk.truncate(512 * 1024 * 1024)
    gate = path / "commit"
    slow = Path(str(gate) + ".slow")
    pause = Path(str(gate) + ".pause")
    log = path / "server.log"
    environment = {"LAVIK_TX_COMMIT_TEST_GATE": str(gate)}
    members = [f"{i:04d}-".encode() + b"m" * 251 for i in range(128)]
    fields = [part for member in members for part in (member, "old")]
    scored = [part for i, member in enumerate(members) for part in (i, member)]
    writes = (
        (("HSET", "hash", *fields), b"HSET hash new 1", ("HGET", "hash", "new"), b"1"),
        (("SADD", "set", *members), b"SADD set new", ("SCARD", "set"), b"129"),
        (("RPUSH", "list", *members), b"RPUSH list new", ("LLEN", "list"), b"129"),
        (("ZADD", "zset", *scored), b"ZADD zset 1 new", ("ZCARD", "zset"), b"129"),
        (
            ("HSET", "ttl", *fields),
            b"EXPIREAT ttl 4102444800",
            ("EXPIRETIME", "ttl"),
            b"4102444800",
        ),
    )
    with server(binary, path, checkpoint=False, environment=environment) as (
        client,
        process,
    ):
        for seed, _, _, _ in writes:
            command(client, *seed)
        drain(client)
        # The stop releases the queue. The slow disk keeps it full until the
        # stop has reached the waiting writes.
        slow.touch()
        pause.touch()
        count = int(stats(client)[b"tx_commit_queue_high_watermark"]) - 1
        assert (
            client.batch(
                [[b"MSET", b"a%d" % i, b"1", b"b%d" % i, b"1"] for i in range(count)]
            )
            == [b"OK"] * count
        )
        assert stats(client)[b"tx_commit_backpressure_waits"] == b"0"
        port = client.socket.getpeername()[1]
        writers = [Client(port) for _ in writes]
        try:
            for writer, (_, write, _, _) in zip(writers, writes):
                writer.socket.sendall(write + b"\r\n")
            wait_for(
                lambda: int(stats(client)[b"tx_commit_backpressure_waits"])
                == len(writes),
                "the writes do not wait for the queue",
            )
            process.send_signal(signal.SIGTERM)
            wait_for(
                lambda: "all active requests drained" in log.read_text(),
                "the stop does not release the waiting writes",
            )
            slow.unlink()
            assert process.wait(timeout=60) == 0, log.read_text()
        finally:
            for writer in writers:
                writer.close()
    pause.unlink()
    with server(binary, path, checkpoint=False) as (client, _):
        assert command(client, "DBSIZE") == b"%d" % (2 * count + len(writes))
        for _, _, query, expected in writes:
            assert command(client, *query) == expected, query


def dependent_batch(
    binary, path, *, rollover=False, crash=False, failure=None, shutdown=False
):
    """Dependent roots share a durable prefix, including the rollover retry."""
    path.mkdir()
    with (path / "data").open("wb") as disk:
        disk.truncate(512 * 1024 * 1024)
    base = path / "commit"
    pause = Path(str(base) + ".pause")
    environment = {
        "LAVIK_TX_COMMIT_TEST_GATE": str(base),
        "LAVIK_TX_CLEANER_START_PAUSED": "1",
    }
    if crash:
        environment["LAVIK_CRASH_POINT"] = "tx-commit-batch-before-flush"
    members = [f"{i:04d}-".encode() + b"m" * 251 for i in range(128)]
    changed = (0, 64, 127)

    def verify(client, count):
        scores = [
            str(i + 0.25).encode() if i in changed[:count] else str(i).encode()
            for i in range(128)
        ]
        assert command(client, "ZMSCORE", "target", *members) == scores
        assert command(client, "ZRANGE", "target", 0, -1, "WITHSCORES") == [
            part for member, score in zip(members, scores) for part in (member, score)
        ]

    with server(binary, path, checkpoint=False, environment=environment) as (
        client,
        process,
    ):
        command(
            client,
            "ZADD",
            "target",
            *(part for i, member in enumerate(members) for part in (i, member)),
        )
        drain(client)
        pause.touch()
        if rollover:
            Path(str(base) + ".rollover").touch()
        log_start = len((path / "server.log").read_text())
        for i in changed:
            assert (
                command(client, "ZINCRBY", "target", "0.25", members[i])
                == str(i + 0.25).encode()
            )
        assert stats(client)[b"storage_tx_commits_pending"] == b"3"
        verify(client, 3)
        if failure:
            Path(str(base) + "." + failure).touch()
        if not shutdown:
            pause.unlink()
        if shutdown:
            # Shutdown releases the paused drain itself. A prefix-boundary
            # retry must still finish accepted work when admission has closed.
            process.send_signal(signal.SIGTERM)
            assert process.wait(timeout=30) == 0, (path / "server.log").read_text()
        elif crash:
            assert process.wait(timeout=30) == 86, (path / "server.log").read_text()
        elif failure:
            wait_for(
                lambda: stats(client)[b"storage_durability_failed"] == b"1",
                "dependent batch failure did not fence serving",
            )
            assert stats(client)[b"storage_tx_commits_pending"] == b"0"
            process.kill()
            process.wait(timeout=30)
        else:
            drain(client)
            assert stats(client)[b"tx_commit_retries"] == b"0"
            verify(client, 3)
            process.kill()
            process.wait(timeout=30)
        log = (path / "server.log").read_text()[log_start:]
        events = re.findall(r"tx commit test (appended|durable) txid=(\d+)", log)
        locations = re.findall(
            r"tx commit test location txid=(\d+) block=(\d+) epoch=(\d+)", log
        )
        if not crash and not failure:
            ids = [txid for phase, txid in events if phase == "appended"]
            assert len(ids) == 3, events
            if rollover:
                assert "tx commit test forced prefix rollover" in log
                assert events.index(("durable", ids[0])) < events.index(
                    ("appended", ids[1])
                ), events
                assert locations[0][1:] != locations[1][1:], locations
            else:
                assert events[:3] == [("appended", txid) for txid in ids], events
                assert len({location[1:] for location in locations}) == 1, locations
        elif crash:
            # Same-block batching must reach the boundary with all decisions
            # appended. Rollover must stop before appending its first successor.
            assert len(locations) == (1 if rollover else 3), log

    with server(binary, path, checkpoint=False) as (client, process):
        recovered = command(client, "ZMSCORE", "target", *(members[i] for i in changed))
        count = sum(
            score == str(i + 0.25).encode() for i, score in zip(changed, recovered)
        )
        if not crash and not failure:
            assert count == 3, recovered
        # An interrupted flush may expose an old prefix or the complete batch,
        # but never a successor whose inherited page versions are uncommitted.
        verify(client, count)
    assert process.returncode == 0


def overwritten(binary, path, workers, operation, committed):
    """A successor of a pending transaction never survives it alone."""
    path.mkdir()
    with (path / "data").open("wb") as disk:
        disk.truncate(512 * 1024 * 1024)
    base = path / "commit"
    fault = Path(str(base) + ".full")
    # Only the first transaction meets the fault. Its commit stays pending while
    # other commit queues keep running.
    environment = {
        "LAVIK_TX_COMMIT_TEST_GATE": str(base),
        "LAVIK_TX_COMMIT_TEST_TXID": "1",
    }
    successors = {
        "set": [("SET", "a", "11"), ("SET", "a", "12")],
        "delete": [("DEL", "a")],
        "recreate": [("DEL", "a"), ("SET", "a", "12")],
        "expire": [("PEXPIRE", "a", 3600000)],
        "extent": [("SET", "a", b"x" * 300000)],
        "transaction": [("MSET", "a", "12", "c{}", "1")],
        "mixed": [("MSET", "a", "11", "c{}", "1"), ("APPEND", "a", "0")],
        "direct": [("SORT", "list", "STORE", "a")],
    }[operation]
    with server(
        binary, path, checkpoint=False, workers=workers, environment=environment
    ) as (client, process):
        assert command(client, "SET", "a", "old") == b"OK"
        assert command(client, "SET", "b", "old") == b"OK"
        command(client, "RPUSH", "list", "2", "1")
        drain(client)
        fault.touch()
        assert command(client, "MSET", "a", "10", "b", "10") == b"OK"
        wait_for(lambda: int(stats(client)[b"tx_commit_retries"]) >= 1, "no retry")
        # One connection per worker, so that every commit queue is a candidate.
        port = client.socket.getpeername()[1]
        others = [Client(port) for _ in range(2 * workers)]
        for i, other in enumerate(others):
            for args in successors:
                args = [str(a).format(i) if a == "c{}" else a for a in args]
                if operation == "direct":
                    # Waits for its predecessor while it holds the key.
                    other.socket.sendall(b"SORT list STORE a\r\n")
                else:
                    command(other, *args)
            if operation == "direct":
                break
        if operation == "direct":
            others[0].socket.settimeout(1)
            try:
                raise AssertionError(others[0].socket.recv(100))
            except TimeoutError:
                pass
        if committed:
            fault.unlink()
            if operation == "direct":
                # Nothing is pending for a moment before this one commits.
                others[0].socket.settimeout(30)
                assert others[0].response() == b"2"
            drain(client)
        else:
            wait_for(
                lambda: stats(client)[b"storage_dirty_staging_bytes"] == b"0",
                "successors were not flushed",
            )
            assert stats(client)[b"storage_tx_commits_pending"] != b"0"
        process.kill()
        process.wait(timeout=30)
        for other in others:
            other.close()
    log = (path / "server.log").read_text()
    if not committed:
        assert "tx commit test appended txid=1 " not in log
    with server(binary, path, checkpoint=False, workers=workers) as (client, process):
        kind = command(client, "TYPE", "a")
        a = command(client, "GET", "a") if kind != b"list" else kind
        b = command(client, "GET", "b")
        created = [command(client, "GET", f"c{i}") for i in range(2 * workers)]
        if not committed:
            assert (a, b) == (b"old", b"old"), (a and a[:20], b)
            assert command(client, "PTTL", "a") == b"-1"
            assert created == [None] * len(created), created
        else:
            assert b == b"10", b
            assert a == {
                "delete": None,
                "expire": b"10",
                "extent": b"x" * 300000,
                "direct": b"list",
                "mixed": b"110",
            }.get(operation, b"12"), a
            if operation in ("transaction", "mixed"):
                assert created == [b"1"] * len(created), created
    assert process.returncode == 0


def overwritten_pages(binary, path, operation, committed):
    """Pages of the version before a transaction stay until its commit."""
    path.mkdir()
    with (path / "data").open("wb") as disk:
        disk.truncate(256 * 1024 * 1024)
    pause = path / "commit.pause"
    environment = {"LAVIK_TX_COMMIT_TEST_GATE": str(path / "commit")}
    # Each hash fills whole blocks, and all of them take a third of the 23
    # blocks for foreground writes.
    hashes, fields = [f"hash{i}" for i in range(3)], 100000
    values = [f"{i:0200}".encode() for i in range(fields)]
    filler = b"x" * 100000

    with server(binary, path, checkpoint=False, environment=environment) as (
        client,
        process,
    ):
        for key in hashes:
            pairs = (x for i in range(fields) for x in (f"f{i}", values[i]))
            assert int(command(client, "HSET", key, *pairs)) == fields
        drain(client)
        pause.touch()
        for key in hashes:
            # Replaces one page and the root, shares the other pages.
            assert command(client, "HSET", key, "f7", "new") == b"0"
            assert int(command(client, "HLEN", key)) == fields
            if operation == "set":
                assert command(client, "SET", key, "new") == b"OK"
            else:
                assert command(client, "DEL", key) == b"1"
        wait_for(
            lambda: stats(client)[b"storage_dirty_staging_bytes"] == b"0",
            "successors were not flushed",
        )
        assert int(stats(client)[b"storage_tx_commits_pending"]) == len(hashes)
        if committed:
            pause.unlink()
            drain(client)
        # Fits only if the pages were given back: about 1100 values fit without
        # them. With them it is at least 1220, and more as cleaning goes on.
        enough = 1160
        written = 0
        deadline = time.monotonic() + (30 if committed else 3)
        while written < enough and time.monotonic() < deadline:
            try:
                command(client, "SET", f"filler{written}", filler)
                written += 1
            except AssertionError as error:
                assert b"disk space" in error.args[0], error
                time.sleep(0.05)
        assert (written == enough) == committed, written
        process.kill()
        process.wait(timeout=30)
    with server(binary, path, checkpoint=False) as (client, process):
        for key in hashes:
            if committed:
                expected = b"new" if operation == "set" else None
                assert command(client, "GET", key) == expected
            else:
                names = (f"f{i}" for i in range(fields))
                assert int(command(client, "HLEN", key)) == fields
                assert command(client, "HMGET", key, *names) == values
    assert process.returncode == 0


def overwritten_backpressure(binary, path):
    """A long chain stays in one commit queue and its clients wait for room."""
    path.mkdir()
    with (path / "data").open("wb") as disk:
        disk.truncate(512 * 1024 * 1024)
    base = path / "commit"
    fault = Path(str(base) + ".full")
    environment = {
        "LAVIK_TX_COMMIT_TEST_GATE": str(base),
        "LAVIK_TX_COMMIT_TEST_TXID": "1",
    }
    connections, requests = 32, 200
    with server(binary, path, checkpoint=False, workers=4, environment=environment) as (
        client,
        process,
    ):
        fault.touch()
        assert command(client, "MSET", "a", "0", "b", "0") == b"OK"
        wait_for(lambda: int(stats(client)[b"tx_commit_retries"]) >= 1, "no retry")
        port = client.socket.getpeername()[1]
        others = [Client(port) for _ in range(connections)]
        for i, other in enumerate(others):
            other.socket.sendall(
                b"".join(
                    b"MSET a %d b %d\r\n" % (n, n)
                    for n in range(i * requests + 1, (i + 1) * requests + 1)
                )
            )
        # Every connection has one request more than the queue has room for.
        wait_for(
            lambda: int(stats(client)[b"tx_commit_backpressure_waits"]) >= connections,
            "watermark never reached",
        )
        pending = int(stats(client)[b"storage_tx_commits_pending"])
        assert 4096 <= pending <= 4096 + 2 * connections, pending
        fault.unlink()
        for other in others:
            other.socket.settimeout(60)
            replies = b""
            while len(replies) < 5 * requests:
                chunk = other.socket.recv(65536)
                assert chunk, (
                    f"connection closed after {len(replies)} of {5 * requests} reply bytes"
                )
                replies += chunk
            assert replies == b"+OK\r\n" * requests, replies[:100]
            other.close()
        drain(client)
        final = command(client, "MGET", "a", "b")
        process.kill()
        process.wait(timeout=30)
    with server(binary, path, checkpoint=False, workers=4) as (client, process):
        assert command(client, "MGET", "a", "b") == final
        assert final[0] == final[1] != b"0", final
    assert process.returncode == 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary")
    parser.add_argument(
        "--case",
        choices=(
            "all",
            "natural",
            "shutdown",
            "injected",
            "matrix",
            "superseded",
            "dependent",
            "overwritten",
            "joined",
        ),
        default="all",
    )
    args = parser.parse_args()
    if (
        args.case not in ("all", "natural", "shutdown")
        and os.environ.get("LAVIK_TEST_FAULTS_AVAILABLE", "1") != "1"
    ):
        # Standalone fault cases have no coverage without the hooks. Keep the
        # combined run available for its natural and shutdown scenarios.
        print(f"SKIP {args.case}: test faults are unavailable", flush=True)
        raise SystemExit(77)
    root = Path(
        tempfile.mkdtemp(
            prefix="lavik-tx-commit-retry-", dir=os.environ.get("LAVIK_TEST_DATA_DIR")
        )
    )
    print(f"artifacts: {root}", flush=True)
    if (
        args.case in ("all", "dependent")
        and os.environ.get("LAVIK_TEST_FAULTS_AVAILABLE", "1") == "1"
    ):
        for rollover in (False, True):
            for crash in (False, True):
                dependent_batch(
                    args.binary,
                    root / f"dependent-{rollover}-{crash}",
                    rollover=rollover,
                    crash=crash,
                )
                print(f"PASS dependent rollover={rollover} crash={crash}", flush=True)
            dependent_batch(
                args.binary,
                root / f"dependent-shutdown-{rollover}",
                rollover=rollover,
                shutdown=True,
            )
            print(f"PASS dependent shutdown rollover={rollover}", flush=True)
        for failure in ("terminal", "flush-fail"):
            dependent_batch(args.binary, root / f"dependent-{failure}", failure=failure)
            print(f"PASS dependent failure={failure}", flush=True)
    if (
        args.case in ("all", "overwritten")
        and os.environ.get("LAVIK_TEST_FAULTS_AVAILABLE", "1") == "1"
    ):
        for operation in (
            "set",
            "delete",
            "recreate",
            "expire",
            "extent",
            "transaction",
            "mixed",
            "direct",
        ):
            for workers in (1, 4):
                for committed in (False, True):
                    name = f"{operation}-{workers}-{committed}"
                    overwritten(
                        args.binary,
                        root / f"overwritten-{name}",
                        workers,
                        operation,
                        committed,
                    )
                    print(f"PASS overwritten {name}", flush=True)
        for operation in ("set", "delete"):
            for committed in (False, True):
                name = f"pages-{operation}-{committed}"
                overwritten_pages(
                    args.binary, root / f"overwritten-{name}", operation, committed
                )
                print(f"PASS overwritten {name}", flush=True)
        overwritten_backpressure(args.binary, root / "overwritten-backpressure")
        print("PASS overwritten backpressure", flush=True)
    if (
        args.case in ("all", "joined")
        and os.environ.get("LAVIK_TEST_FAULTS_AVAILABLE", "1") == "1"
    ):
        joined(args.binary, root / "joined")
        print("PASS joined", flush=True)
    for checkpoint in (False, True):
        if args.case in ("all", "natural"):
            for kind in ("mset", "exec", "lua"):
                natural(args.binary, root / f"{kind}-{checkpoint}", kind, checkpoint)
                print(f"PASS {kind} checkpoint={checkpoint}", flush=True)
        if args.case in ("all", "shutdown"):
            natural(
                args.binary,
                root / f"shutdown-{checkpoint}",
                "mset",
                checkpoint,
                shutdown=True,
            )
            print(f"PASS shutdown checkpoint={checkpoint}", flush=True)
        if (
            args.case in ("all", "injected")
            and os.environ.get("LAVIK_TEST_FAULTS_AVAILABLE", "1") == "1"
        ):
            for failure in (None, "terminal", "flush-fail", "shutdown"):
                injected(
                    args.binary,
                    root / f"injected-{failure}-{checkpoint}",
                    checkpoint,
                    failure,
                )
                print(f"PASS injected={failure} checkpoint={checkpoint}", flush=True)
        if (
            args.case in ("all", "superseded")
            and os.environ.get("LAVIK_TEST_FAULTS_AVAILABLE", "1") == "1"
        ):
            for operation in (
                "overwrite",
                "delete",
                "expire",
                "flushdb",
                "flushall",
            ):
                superseded(
                    args.binary,
                    root / f"{operation}-{checkpoint}",
                    operation,
                    checkpoint,
                )
                print(f"PASS {operation} checkpoint={checkpoint}", flush=True)
    if (
        args.case in ("all", "matrix")
        and os.environ.get("LAVIK_TEST_FAULTS_AVAILABLE", "1") == "1"
    ):
        for workers in (1, 3):
            for name, case in matrix_cases().items():
                matrix(args.binary, root / f"{name}-{workers}", workers, name, case)
                print(f"PASS {name} workers={workers}", flush=True)
            borrowed_and_direct(args.binary, root / f"borrowed-{workers}", workers)
            print(f"PASS borrowed and direct workers={workers}", flush=True)
        backpressure_shutdown(args.binary, root / "backpressure-shutdown")
        print("PASS backpressure shutdown", flush=True)
        slow_shutdown(args.binary, root / "slow-shutdown")
        print("PASS slow shutdown", flush=True)
        buffered_shutdown(args.binary, root / "buffered-shutdown")
        print("PASS buffered shutdown", flush=True)
        waiting_shutdown(args.binary, root / "waiting-shutdown")
        print("PASS waiting shutdown", flush=True)
    # Keep logs for CI diagnostics without retaining successful test devices.
    for disk in root.glob("*/data"):
        disk.unlink()


if __name__ == "__main__":
    main()
