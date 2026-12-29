#!/usr/bin/env python3
# Copyright (C) 2026 EloqData Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The primary alone decides when a key expires.

The replica is stopped while the primary writes close to the deadlines, and it
applies the commands after the deadlines have passed.
"""

import contextlib
import os
from pathlib import Path
import signal
import sys
import tempfile
import threading
import time

from redis_follower_smoke import Client, H, process, reject
from replication_observability_e2e import faults, wait

SEEDS = {
    "string": ("SET", "{}", "10"),
    "list": ("RPUSH", "{}", "a", "b"),
    "hash": ("HSET", "{}", "f", "1"),
    "set": ("SADD", "{}", "a", "b"),
    "zset": ("ZADD", "{}", "1", "a"),
    "stream": ("XADD", "{}", "1-0", "f", "v"),
    # Stored in pages.
    "large": ("SET", "{}", "x" * 20000),
}

# Each write gets a key of its own type and "{}2", a second one.
WRITES = {
    "string": [
        ("APPEND", "{}", "x"),
        ("SETRANGE", "{}", "3", "x"),
        ("INCR", "{}"),
        ("SETBIT", "{}", "47", "1"),
        ("SET", "{}", "new", "KEEPTTL"),
        ("GETEX", "{}", "PERSIST"),
        ("MSETNX", "{}", "new", "{}2", "new"),
    ],
    "large": [("APPEND", "{}", "x"), ("SETRANGE", "{}", "9", "x")],
    "list": [
        ("RPUSH", "{}", "x"),
        ("LSET", "{}", "0", "x"),
        ("LINSERT", "{}", "BEFORE", "b", "x"),
        ("LPOP", "{}"),
        ("LMOVE", "{}", "{}2", "LEFT", "RIGHT"),
    ],
    "hash": [("HSET", "{}", "g", "x"), ("HINCRBY", "{}", "f", "1")],
    "set": [
        ("SADD", "{}", "x"),
        ("SMOVE", "{}", "{}2", "a"),
        ("SUNIONSTORE", "{}2", "{}"),
    ],
    "zset": [("ZINCRBY", "{}", "1", "a"), ("ZADD", "{}", "2", "x")],
    "stream": [("XADD", "{}", "2-0", "f", "v")],
}
for commands in WRITES.values():
    commands += [
        ("PERSIST", "{}"),
        ("PEXPIRE", "{}", "600000"),
        ("RENAME", "{}", "{}2"),
        ("RENAMENX", "{}", "{}2"),
        ("COPY", "{}", "{}2"),
    ]

SCRIPT = "return redis.pcall(unpack(ARGV))"

# The primary fails each transactional write to the key "fail" and each write of
# a large collection to the key "store".
FAULTS = {
    "LAVIK_FAIL_TX_WRITE": "fail",
    "LAVIK_FAIL_GROUP_AUX_KEY": "store",
    "LAVIK_FAIL_GROUP_AUX_NTH": "1",
}
LARGE = [letter * 4096 for letter in "abc"]

# Writes that prepare the keys, a command that fails after its first write and
# is rolled back, and a write to the key that it restored.
ROLLBACKS = [
    (
        [("RPUSH", "{}", "a")],
        ("LMOVE", "{}", "fail", "LEFT", "RIGHT"),
        ("RPUSH", "{}", "b"),
    ),
    ([("SADD", "{}", "a")], ("SMOVE", "{}", "fail", "a"), ("SADD", "{}", "b")),
    (
        [("SET", "{}", "old", "PX", "600000")],
        ("MSET", "{}", "new", "fail", "new"),
        ("APPEND", "{}", "x"),
    ),
    (
        [("SET", "store", "old"), ("SADD", "{}", *LARGE)],
        ("SUNIONSTORE", "store", "{}"),
        ("APPEND", "store", "x"),
    ),
    (
        [
            ("SET", "store", "old"),
            ("ZADD", "{}", "1", LARGE[0], "2", LARGE[1], "3", LARGE[2]),
        ],
        ("ZUNIONSTORE", "store", "1", "{}"),
        ("APPEND", "store", "x"),
    ),
    (
        [("SET", "store", "old"), ("RPUSH", "{}", *LARGE)],
        ("SORT", "{}", "ALPHA", "STORE", "store"),
        ("APPEND", "store", "x"),
    ),
]
ROLLBACK_SCRIPT = """
local count = tonumber(ARGV[1])
local failed = redis.pcall(unpack(ARGV, 2, count + 1))
redis.call(unpack(ARGV, count + 2))
return failed.err
"""


def fill(command, key):
    return [argument.replace("{}", key) for argument in command]


def run(client, mode, command):
    """Runs one command alone, in a transaction or in a script."""
    try:
        if mode == "multi":
            client.call("MULTI")
            client.call(*command)
            return client.call("EXEC")
        if mode == "script":
            keys = [a for a in command[1:] if a.startswith("k:")]
            return client.call("EVAL", SCRIPT, len(keys), *keys, *command)
        return client.call(*command)
    except H.Failure:
        return None


def value(client, key):
    """Type, content and deadline. A key that has expired counts as missing."""
    kind = client.call("TYPE", key)
    read = {
        "string": ("GET", key),
        "list": ("LRANGE", key, 0, -1),
        "hash": ("HGETALL", key),
        "set": ("SMEMBERS", key),
        "zset": ("ZRANGE", key, 0, -1, "WITHSCORES"),
        "stream": ("XRANGE", key, "-", "+"),
    }
    if kind == "none":
        return None
    content = client.call(*read[kind])
    if kind == "set":
        content = sorted(content)
    return kind, content, client.call("PEXPIRETIME", key)


def info(client, section, field):
    text = client.call("INFO", section)
    text = text.decode() if isinstance(text, bytes) else text
    return text.split(f"{field}:")[1].split("\r\n")[0]


def synchronized(primary, replica, mark):
    # The marks reach every flow.
    for i in range(32):
        primary.call("SET", f"mark:{i}", mark)

    def applied():
        try:
            return all(replica.call("GET", f"mark:{i}") == mark for i in range(32))
        except H.Failure:  # LOADING, if the link ended
            return False

    wait("replica applied all writes", applied)


def compare(primary, replica, keys, step):
    different = [
        (key, value(primary, key), value(replica, key))
        for key in keys
        if value(primary, key) != value(replica, key)
    ]
    assert not different, f"{step}: {len(different)} keys: {different[:5]}"


def full_synchronizations(replica_log):
    return replica_log.read_text().count("native FULL started side=target")


def removed(primary, replica):
    for client in (primary, replica):
        wait("expired keys are removed", lambda: client.call("DBSIZE") == 32)


def exercise_removal(primary, replica):
    """The replica removes expired keys that nobody touches again."""
    for i in range(500):
        primary.call("SET", f"expired:{i}", "v", "PX", 300)
    synchronized(primary, replica, "expiring")
    removed(primary, replica)


def exercise_export(primary, port, replica):
    """A Redis replica attaches again and again while keys expire."""
    stopped = threading.Event()
    errors = []

    def write():
        try:
            with contextlib.closing(Client(port)) as client:
                n = 0
                while not stopped.is_set():
                    n += 1
                    client.call("SET", f"export:{n % 5000}", "v", "PX", n % 50 + 1)
        except Exception as error:
            errors.append(error)

    writers = [threading.Thread(target=write) for _ in range(4)]
    for writer in writers:
        writer.start()
    try:
        for _ in range(30):
            replica.call("REPLICAOF", "NO", "ONE")
            replica.call("REPLICAOF", "127.0.0.1", port)
            wait(
                "the export ends its snapshot",
                lambda: info(replica, "replication", "master_link_status") == "up",
            )
    finally:
        stopped.set()
        for writer in writers:
            writer.join()
    assert not errors, errors
    synchronized(primary, replica, "exported")
    removed(primary, replica)


def binary_call(client, *args):
    """Client.call() accepts and returns only text."""
    args = [arg if isinstance(arg, bytes) else str(arg).encode() for arg in args]
    client.socket.sendall(
        b"*%d\r\n" % len(args)
        + b"".join(b"$%d\r\n%b\r\n" % (len(arg), arg) for arg in args)
    )
    line = client.reader.readline()
    assert line[:1] in (b"+", b":", b"$"), line
    if line[:1] != b"$":
        return line
    return client.reader.read(int(line[1:]) + 2)[:-2]


def exercise_unchanged(primary, port, replica):
    """Commands that find a key which has expired and is not removed yet."""
    # None of them creates the key, and most do not fit the type of its value.
    commands = [
        ("DEL", "{}"),
        ("UNLINK", "{}", "{}2"),
        ("SORT", "{}2", "ALPHA", "STORE", "{}"),
        ("SINTERSTORE", "{}", "{}2", "{}3"),
        ("ZUNIONSTORE", "{}", "1", "{}2"),
        ("LPOP", "{}"),
        ("RPUSHX", "{}", "x"),
        ("HDEL", "{}", "f"),
        ("SREM", "{}", "a"),
        ("ZREM", "{}", "a"),
        ("XADD", "{}", "NOMKSTREAM", "2-0", "f", "v"),
        ("GEORADIUS", "{}", "0", "0", "1", "km"),
        ("GEORADIUSBYMEMBER", "{}", "missing", "1", "km"),
    ]
    cases = [
        (f"k:unchanged:{mode}:{kind}:{i}", mode, kind, command)
        for mode in ("single", "multi", "script")
        for kind in SEEDS
        for i, command in enumerate(commands)
        # Scripts do not support GEORADIUS.
        if mode != "script" or not command[0].startswith("GEORADIUS")
    ]
    for key, _, kind, _ in cases:
        primary.call(*fill(SEEDS[kind], key))
    deadline = int(time.time() * 1000) + 500
    for key, *_ in cases:
        primary.call("PEXPIREAT", key, deadline)
    synchronized(primary, replica, "unchanged")
    time.sleep(max(0, deadline / 1000 + 0.05 - time.time()))
    for key, mode, _, command in cases:
        reply = run(primary, mode, fill(command, key))
        if command[0].startswith("GEORADIUS"):
            assert reply == ([[]] if mode == "multi" else []), (mode, command, reply)

    # A script holds the key until the deadline of a waiting command has passed.
    hold = "for i = 1, 20000 do redis.call('GET', KEYS[1]) end"
    primary.call("SET", "dump:string", "v")
    primary.call("RPUSH", "dump:list", "a", "b")
    dumps = {
        kind: binary_call(primary, "DUMP", f"dump:{kind}")
        for kind in ("string", "list")
    }
    primary.call("DEL", "dump:string", "dump:list")

    def expire(kind, key):
        if kind == "pexpire":
            return ("PEXPIRE", key, 5)
        deadline = int(time.time() * 1000) + 5
        return ("RESTORE", key, deadline, dumps[kind], "REPLACE", "ABSTTL")

    with contextlib.closing(Client(port)) as other:
        for i in range(5):
            for kind in ("pexpire", *dumps):
                key = f"held:{kind}:{i}"
                primary.call("SET", key, "v")
                script = threading.Thread(
                    target=other.call, args=("EVAL", hold, 1, key)
                )
                script.start()
                time.sleep(0.005)
                binary_call(primary, *expire(kind, key))
                script.join()


def exercise_elapsed(primary, replica):
    """A deadline in the past removes a key in the middle of a transaction."""
    keys = []
    for kind, commands in WRITES.items():
        for mode in ("multi", "script"):
            key = f"elapsed:{mode}:{kind}"
            keys.append(key)
            primary.call(*fill(SEEDS[kind], key))
            remove = ["PEXPIREAT", key, "1000"]
            if kind == "string":
                remove = ["GETEX", key, "PXAT", "1000"]
            create = fill(commands[0], key)
            if mode == "multi":
                primary.call("MULTI")
                primary.call(*remove)
                primary.call(*create)
                primary.call("EXEC")
            else:
                script = (
                    f"redis.call(unpack(ARGV, 1, {len(remove)})) "
                    f"return redis.pcall(unpack(ARGV, {len(remove) + 1}))"
                )
                primary.call("EVAL", script, 1, key, *remove, *create)
    synchronized(primary, replica, "elapsed")
    compare(primary, replica, keys, "deadline in the past")


def exercise_live(primary, replica):
    """A command that changes nothing, then PERSIST: the replica keeps the key."""
    commands = [
        ("list", ("LREM", "{}", "0", "missing")),
        ("hash", ("HSETNX", "{}", "f", "2")),
        ("set", ("SREM", "{}", "missing")),
        ("zset", ("ZREM", "{}", "missing")),
        # Changes only its source.
        ("set", ("SMOVE", "{}2", "{}", "a")),
    ]
    script = "redis.call(unpack(ARGV)); return redis.call('PERSIST', KEYS[1])"
    keys = []
    for i, (kind, command) in enumerate(commands):
        for mode in ("multi", "script"):
            key = f"k:live:{mode}:{kind}:{i}"
            keys += [key, key + "2"]
            for name in (key, key + "2"):
                primary.call(*fill(SEEDS[kind], name))
            primary.call("PEXPIRE", key, 600000)
            if mode == "multi":
                primary.call("MULTI")
                primary.call(*fill(command, key))
                primary.call("PERSIST", key)
                primary.call("EXEC")
            else:
                primary.call("EVAL", script, 2, key, key + "2", *fill(command, key))
    synchronized(primary, replica, "live")
    compare(primary, replica, keys, "no change before PERSIST")
    primary.call("DEL", *keys)


def exercise_function_flush(primary, replica):
    """A FUNCTION subcommand cannot suppress the DEL for a key of the same name."""
    primary.call("SADD", "FLUSH", "old")
    synchronized(primary, replica, "before-function-flush")
    assert replica.call("SMEMBERS", "FLUSH") == ["old"]
    primary.call("PEXPIRE", "FLUSH", 100)
    wait("FLUSH expired", lambda: primary.call("EXISTS", "FLUSH") == 0)
    primary.call("MULTI")
    primary.call("FUNCTION", "FLUSH")
    primary.call("SADD", "FLUSH", "new")
    result = primary.call("EXEC")
    assert result == ["OK", 1], result
    synchronized(primary, replica, "after-function-flush")
    for client in (primary, replica):
        actual = value(client, "FLUSH")
        assert actual == ("set", ["new"], -1), actual


def exercise_rollback(primary, replica):
    """A command fails in a transaction, and a later one writes its key."""
    for mode in ("multi", "script"):
        for i, (seeds, failing, following) in enumerate(ROLLBACKS):
            # Sorted-set store destination routing inside Lua scripts is added
            # in a separate pull request.
            if mode == "script" and failing[0] == "ZUNIONSTORE":
                continue
            key = f"k:rollback:{mode}:{i}"
            for command in seeds:
                primary.call(*fill(command, key))
            failing, following = fill(failing, key), fill(following, key)
            if mode == "multi":
                primary.call("MULTI")
                primary.call(*failing)
                primary.call(*following)
                reject(primary, ("EXEC",), "injected")
                # The client stops at the error, the first of the two replies.
                assert primary.reader.readline()[:1] == b":", failing[0]
            else:
                error = primary.call(
                    "EVAL",
                    ROLLBACK_SCRIPT,
                    3,
                    key,
                    "fail",
                    "store",
                    len(failing),
                    *failing,
                    *following,
                )
                assert error and "injected" in error, (failing[0], error)
            synchronized(primary, replica, key)
            compare(primary, replica, [key, "fail", "store"], (mode, failing[0]))


def exercise(primary, replica, replica_log):
    cases = [
        (f"k:{mode}:{kind}:{i}", mode, kind, command)
        for mode in ("single", "multi", "script")
        for kind, commands in WRITES.items()
        for i, command in enumerate(commands)
    ]
    keys = [key + suffix for key, *_ in cases for suffix in ("", "2")]
    stopped = int(info(replica, "server", "process_id"))

    def seed(deadline):
        for key, _, kind, _ in cases:
            primary.call("DEL", key, key + "2")
            primary.call(*fill(SEEDS[kind], key))
            primary.call("PEXPIREAT", key, deadline)

    def write():
        for key, mode, _, command in cases:
            run(primary, mode, fill(command, key))

    # The keys are live on the primary, and expired when the replica gets the
    # commands.
    deadline = int(time.time() * 1000) + 6000
    seed(deadline)
    synchronized(primary, replica, "seeded")
    os.kill(stopped, signal.SIGSTOP)
    try:
        write()
        assert time.time() * 1000 < deadline, "the primary was too slow"
        time.sleep(max(0, deadline / 1000 + 0.05 - time.time()))
    finally:
        os.kill(stopped, signal.SIGCONT)
    synchronized(primary, replica, "written")
    compare(primary, replica, keys, "write before the deadline")
    assert primary.call("PTTL", "k:single:string:0") == -2

    # The primary has dropped the keys, and the replica still holds them.
    deadline = int(time.time() * 1000) + 3000
    seed(deadline)
    synchronized(primary, replica, "again")
    time.sleep(max(0, deadline / 1000 + 0.05 - time.time()))
    write()
    synchronized(primary, replica, "recreated")
    compare(primary, replica, keys, "write after the deadline")

    log = replica_log.read_text()
    for failure in ("ended: -", "failed to apply", "sending an error"):
        assert failure not in log, log[-4000:]


def main():
    with_faults = "--faults" in sys.argv
    if with_faults:
        sys.argv.remove("--faults")
    lavik = sys.argv[1]
    with tempfile.TemporaryDirectory(
        prefix="lavik-replica-expiry-", dir=os.environ.get("LAVIK_TEST_DATA_DIR")
    ) as directory:
        root = Path(directory)
        # Name, command that attaches the replica, server that is Redis.
        cases = [("native", "LAVIK.REPLICAOF", None)]
        if len(sys.argv) > 2:
            cases.append(("import", "REPLICAOF", "primary"))
            cases.append(("export", "REPLICAOF", "replica"))
        for name, attach, redis in cases:

            def start(role):
                return process(
                    sys.argv[2] if redis == role else lavik,
                    root / f"{name}-{role}",
                    role,
                    redis=redis == role,
                )

            with (
                start("primary") as (primary, port, _),
                start("replica") as (replica, _, log),
            ):
                replica.call(attach, "127.0.0.1", port)
                if redis != "replica":
                    replica.call("READONLY")
                wait(
                    "replica is online",
                    lambda: info(replica, "replication", "master_link_status") == "up",
                )
                exercise_removal(primary, replica)

                def expire_every(ms):
                    if redis != "primary":
                        primary.call(
                            "CONFIG", "SET", "active-expiration-interval-ms", ms
                        )

                # The writes below shall meet expired keys.
                if redis == "replica":
                    exercise_export(primary, port, replica)
                # A cycle that has started to wait keeps its interval.
                expire_every(8000)
                synchronizations = full_synchronizations(log)
                exercise_unchanged(primary, port, replica)
                expire_every(10)
                removed(primary, replica)
                # A command that failed on the replica would have started one.
                assert full_synchronizations(log) == synchronizations
                expire_every(600000)
                exercise_elapsed(primary, replica)
                exercise_live(primary, replica)
                if redis is None:
                    exercise_function_flush(primary, replica)
                exercise(primary, replica, log)
            print(f"PASS: {name}", flush=True)
        if with_faults:
            with (
                process(lavik, root / "rollback-replica", "replica") as (replica, _, _),
                faults(**FAULTS),
                process(lavik, root / "rollback-primary", "primary") as (
                    primary,
                    port,
                    _,
                ),
            ):
                replica.call("LAVIK.REPLICAOF", "127.0.0.1", port)
                replica.call("READONLY")
                wait(
                    "replica is online",
                    lambda: info(replica, "replication", "master_link_status") == "up",
                )
                exercise_rollback(primary, replica)
            print("PASS: rollback", flush=True)


if __name__ == "__main__":
    main()
