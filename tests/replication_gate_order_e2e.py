#!/usr/bin/env python3
# Copyright (C) 2026 EloqData Inc. SPDX-License-Identifier: Apache-2.0
"""Multi-key writes must not hold a database while waiting for a transaction gate.

FLUSH holds the publication-order gate and FULLSYNC_CUT the snapshot gate while
they drain database operations. Pausing the first order-gate owner makes every
later command meet that gate before the drain starts.
"""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import os
from pathlib import Path
import sys
import tempfile
import time

from redis_follower_smoke import Client, process, reject
from replication_observability_e2e import faults, info, wait

HOLD_MS = 3000
HELD = "holding the replication order gate"

# Keys on both workers of the two-worker source, and one reply per command
# after the database was flushed (first) or left alone (second). The client
# reads a null array as an empty list.
WRITES = {
    ("DEL", "string:1", "string:2", "string:3", "string:4"): (0, 4),
    ("BLMPOP", "0.1", 4, "l:1", "l:2", "l:3", "l:4", "LEFT"): ([], ["l:1", ["v"]]),
    ("BZPOPMIN", "z:1", "z:2", "z:3", "z:4", "0.1"): ([], ["z:1", "m", "1"]),
}


def once(port, *args, db=0):
    client = Client(port)
    try:
        assert client.call("SELECT", db) == "OK"
        return client.call(*args)
    finally:
        client.close()


def attach(client, port):
    assert client.call("LAVIK.REPLICAOF", "127.0.0.1", port) == "OK"


def online(client):
    return info(client).get("master_link_status") == "up"


def check(binary, root, *, flush):
    root.mkdir()
    with ExitStack() as stack:
        with faults(LAVIK_REPLICATION_ORDER_HOLD_MS=str(HOLD_MS)):
            source, port, log = stack.enter_context(
                process(binary, root / "source", "source")
            )
        first, _, _ = stack.enter_context(process(binary, root / "first", "first"))
        second, _, _ = stack.enter_context(process(binary, root / "second", "second"))
        attach(first, port)
        wait("first replica did not attach", lambda: online(first))
        for index in range(1, 5):
            assert source.call("SET", f"string:{index}", "v") == "OK"
            assert source.call("RPUSH", f"l:{index}", "v") == 1
            assert source.call("ZADD", f"z:{index}", 1, "m") == 1

        pool = stack.enter_context(ThreadPoolExecutor())
        # Both owners take the order gate and then pause: FLUSHDB before it
        # closes the database, SUNIONSTORE before it enters the snapshot gate.
        owner = ("FLUSHDB",) if flush else ("SUNIONSTORE", "s:1", "s:2", "s:3", "s:4")
        held = pool.submit(once, port, *owner)
        wait("order gate was not held", lambda: HELD in log.read_text(), 10)
        writes = {args: pool.submit(once, port, *args) for args in WRITES}
        time.sleep(0.2)
        assert not held.done(), "the hold ended before the writes were sent"
        if not flush:
            attach(second, port)
        assert held.result() == ("OK" if flush else 0)
        for args, write in writes.items():
            result, expected = write.result(), WRITES[args][0 if flush else 1]
            assert result == expected, (args, result)
        if not flush:
            wait("second replica did not attach", lambda: online(second))
        assert source.call("SET", "after", "v") == "OK"
        wait("replica stopped", lambda: once_read(first, "after") == "v")


def queued_flush(binary, root):
    """FLUSH keeps its place between two writes even after five seconds."""
    root.mkdir()
    with ExitStack() as stack:
        with faults(
            LAVIK_REPLICATION_ORDER_HOLD_MS="6000",
            LAVIK_TRACE_REPLICATION_ADMISSION="1",
        ):
            source, port, log = stack.enter_context(
                process(binary, root / "source", "source")
            )
        replica, _, _ = stack.enter_context(
            process(binary, root / "replica", "replica")
        )
        attach(replica, port)
        wait("replica did not attach", lambda: online(replica))

        pool = stack.enter_context(ThreadPoolExecutor(3))
        write = ("MSET", "string:1", 1, "string:2", 2, "string:3", 3, "string:4", 4)
        before = pool.submit(once, port, *write, "old", 1)
        wait("MSET did not take the order gate", lambda: HELD in log.read_text(), 10)
        flush = pool.submit(once, port, "FLUSHDB")
        wait(
            "FLUSHDB did not reach publication order",
            lambda: "admission completed for FLUSHDB" in log.read_text(),
            5,
        )
        # Both writes use both workers. A polling FLUSH would let the second
        # write pass it and clear the new values, or time out before the handoff.
        after = pool.submit(source.call, *write, "new", 1)
        wait(
            "second MSET did not reach publication order",
            lambda: log.read_text().count("admission completed for MSET") == 2,
            5,
        )
        assert not before.done()
        assert before.result() == "OK"
        assert flush.result() == "OK"
        assert after.result() == "OK"
        assert source.call("WAIT", 1, 10000) == 1
        assert replica.call("READONLY") == "OK"
        for client in (source, replica):
            assert client.call("MGET", "old", "new") == [None, "1"]


def closed_database(binary, root):
    """Writes that wait for one closed database do not stop those of another."""
    root.mkdir()
    hold = root / "hold-keys"
    commands = [("MSET", "a", 1, "b", 2, "c", 3, "d", 4), *WRITES]
    with ExitStack() as stack:
        with faults(LAVIK_KEYS_AFTER_DB_CLOSE_HOLD_FILE=str(hold)):
            source, port, log = stack.enter_context(
                process(binary, root / "source", "source")
            )
        replica, _, _ = stack.enter_context(
            process(binary, root / "replica", "replica")
        )
        attach(replica, port)
        wait("replica did not attach", lambda: online(replica))

        # KEYS and the commands of one database block their threads. The default
        # number of threads depends on the CPUs and can leave none for the other.
        pool = stack.enter_context(ThreadPoolExecutor(1 + 2 * len(commands)))
        hold.touch()
        stack.callback(hold.unlink, missing_ok=True)
        keys = pool.submit(once, port, "KEYS", "*", db=1)
        wait(
            "KEYS did not close its database",
            lambda: "LAVIK_KEYS_AFTER_DB_CLOSE_HOLD_FILE" in log.read_text(),
            10,
        )
        waiting = [pool.submit(once, port, *args, db=1) for args in commands]
        time.sleep(0.2)
        other = [pool.submit(once, port, *args) for args in commands]
        assert [write.result(timeout=10) for write in other] == ["OK", 0, [], []]
        assert not any(write.done() for write in waiting)
        hold.unlink()
        assert keys.result() == []
        assert [write.result() for write in waiting] == ["OK", 0, [], []]


def sleeping_client(binary, root):
    """A client that sleeps in BLPOP keeps no space in the publisher queue."""
    root.mkdir()
    value = "v" * (3 * 512 * 1024)
    with ExitStack() as stack:
        source, port, _ = stack.enter_context(
            process(
                binary,
                root / "source",
                "source",
                extra=("--replication-publish-queue-mb-per-worker", "1"),
            )
        )
        replica, _, _ = stack.enter_context(
            process(binary, root / "replica", "replica")
        )
        attach(replica, port)
        wait("replica did not attach", lambda: online(replica))

        pool = stack.enter_context(ThreadPoolExecutor())
        popped = pool.submit(once, port, "BLPOP", "queue", 0)
        wait(
            "BLPOP did not sleep",
            lambda: "blocked_clients:1\r" in source.call("INFO", "clients") + "\r",
            10,
        )
        # Larger than the queue, so it needs all of the space.
        assert source.call("SET", "large", value) == "OK"
        assert not popped.done(), "the write waited for the sleeping client"
        assert source.call("RPUSH", "queue", value) == 1
        assert popped.result() == ["queue", value]
        assert source.call("WAIT", 1, 10000) == 1, "replica stopped"
        assert once_read(replica, "large") == value
        assert replica.call("LLEN", "queue") == 0, "replica lost the pop"


def group_delivery(binary, root):
    """A later key cannot disappear after the first NOACK delivery."""
    root.mkdir()
    hold = root / "first-delivery"
    pause = "LAVIK_STREAM_AFTER_FIRST_KEY_HOLD_FILE"
    with ExitStack() as stack:
        with faults(
            LAVIK_STREAM_AFTER_FIRST_KEY_HOLD_FILE=str(hold),
            LAVIK_TRACE_REPLICATION_ADMISSION="1",
        ):
            source, port, log = stack.enter_context(
                process(binary, root / "source", "source")
            )
        replica, _, _ = stack.enter_context(
            process(binary, root / "replica", "replica")
        )
        attach(replica, port)
        wait("replica did not attach", lambda: online(replica))
        assert replica.call("READONLY") == "OK"
        pool = stack.enter_context(ThreadPoolExecutor(2))
        # Exercise both the cross-worker queue and the single-owner key set.
        for first, second, remove in (
            ("xa", "{b}k", ("DEL", "{b}k")),
            ("{s}a", "{s}b", ("XGROUP", "DESTROY", "{s}b", "g")),
        ):
            for key in (first, second):
                assert source.call("XADD", key, "1-0", "f", "v") == "1-0"
                assert source.call("XGROUP", "CREATE", key, "g", 0) == "OK"
            args = ("XREADGROUP", "GROUP", "g", "c", "NOACK", "STREAMS")
            start = len(log.read_text())
            hold.touch()
            try:
                read = pool.submit(once, port, *args, first, second, ">", ">")
                wait("first delivery", lambda: pause in log.read_text()[start:], 5)
                removal = pool.submit(source.call, *remove)
                wait(
                    "removal reached publisher admission",
                    lambda: f"admission completed for {remove[0]}"
                    in log.read_text()[start:],
                    5,
                )
                assert not removal.done(), "second key was not locked"
            finally:
                hold.unlink(missing_ok=True)
            assert read.result(timeout=5) == [
                [key, [["1-0", ["f", "v"]]]] for key in (first, second)
            ]
            assert removal.result(timeout=5) == 1
            assert source.call("WAIT", 1, 10000) == 1
            for client in (source, replica):
                assert client.call("XPENDING", first, "g")[0] == 0
                group = client.call("XINFO", "GROUPS", first)[0]
                assert dict(zip(group[::2], group[1::2]))["last-delivered-id"] == "1-0"
                if remove[0] == "DEL":
                    assert client.call("EXISTS", second) == 0
                else:
                    assert client.call("XINFO", "GROUPS", second) == []


def blocked_retry(binary, root, *, stream):
    """A terminal wake must interrupt publisher admission before any mutation."""
    root.mkdir()
    hold = root / "hold-keys"
    with ExitStack() as stack:
        with faults(
            LAVIK_KEYS_AFTER_DB_CLOSE_HOLD_FILE=str(hold),
            LAVIK_TRACE_REPLICATION_ADMISSION="1",
        ):
            source, port, log = stack.enter_context(
                process(
                    binary,
                    root / "source",
                    "source",
                    extra=("--replication-publish-queue-mb-per-worker", "1"),
                )
            )
        replica, _, _ = stack.enter_context(
            process(binary, root / "replica", "replica")
        )
        attach(replica, port)
        wait("replica did not attach", lambda: online(replica))
        client = Client(port)
        stack.callback(client.close)
        client_id = client.call("CLIENT", "ID")
        pool = stack.enter_context(ThreadPoolExecutor(4))
        if stream:
            for key in ("l:1", "l:2"):
                assert source.call("XGROUP", "CREATE", key, "g", 0, "MKSTREAM") == "OK"
            command = (
                "XREADGROUP",
                "GROUP",
                "g",
                "c",
                "BLOCK",
                0,
                "STREAMS",
                "l:1",
                "l:2",
                ">",
                ">",
            )
            blocked = pool.submit(reject, client, command, "UNBLOCKED")
            wake = ("XADD", "l:1", "1-0", "f", "v")
        else:
            command = ("BLPOP", "l:1", "l:2", 2)
            blocked = pool.submit(client.call, *command)
            wake = ("RPUSH", "l:1", "v")
        wait(
            "initial lookup and post-registration recheck did not run",
            lambda: log.read_text().count(f"admission completed for {command[0]}") >= 2,
            5,
        )

        # SET holds all of worker 1's credit while DB 1 is closed. The write
        # on worker 0 in DB 0 can wake the reader, which needs both workers.
        hold.touch()
        stack.callback(hold.unlink, missing_ok=True)
        keys = pool.submit(once, port, "KEYS", "*", db=1)
        wait(
            "KEYS did not close its database",
            lambda: "LAVIK_KEYS_AFTER_DB_CLOSE_HOLD_FILE" in log.read_text(),
            5,
        )
        write = pool.submit(once, port, "SET", "large", "v" * (3 * 512 * 1024), db=1)
        wait(
            "SET did not reserve credit",
            lambda: "admission completed for SET" in log.read_text(),
            5,
        )
        pushed = pool.submit(once, port, *wake)
        wait(
            "retry did not wait for publisher capacity",
            lambda: f"admission waiting for {command[0]}" in log.read_text(),
            5,
        )
        if stream:
            assert source.call("CLIENT", "UNBLOCK", client_id, "ERROR") == 1
            blocked.result(timeout=5)
        else:
            assert blocked.result(timeout=5) == []
        assert not write.done(), "the retry waited for SET to release credit"
        assert pushed.result(timeout=5) == ("1-0" if stream else 1)
        hold.unlink()
        assert keys.result() == []
        assert write.result() == "OK"

        # A subsequent read must still see the data and acquire both owners.
        if stream:
            assert source.call("XPENDING", "l:1", "g")[0] == 0
            assert source.call(*command) == [["l:1", [["1-0", ["f", "v"]]]]]
        else:
            assert source.call("LLEN", "l:1") == 1
            assert source.call(*command) == ["l:1", "v"]


def once_read(client, key):
    client.call("READONLY")
    return client.call("GET", key)


def main():
    parent = os.environ.get("LAVIK_TEST_DATA_DIR")
    root = Path(tempfile.mkdtemp(prefix="replication-gate-order-", dir=parent))
    print(f"evidence: {root}", flush=True)
    check(sys.argv[1], root / "flush", flush=True)
    check(sys.argv[1], root / "attach", flush=False)
    queued_flush(sys.argv[1], root / "queued-flush")
    closed_database(sys.argv[1], root / "closed")
    sleeping_client(sys.argv[1], root / "sleeping")
    group_delivery(sys.argv[1], root / "group-delivery")
    blocked_retry(sys.argv[1], root / "timeout", stream=False)
    blocked_retry(sys.argv[1], root / "unblock", stream=True)
    print("replication gate order: PASS", flush=True)


if __name__ == "__main__":
    main()
