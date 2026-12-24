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

import os
from pathlib import Path
import signal
import sys
import tempfile
import time

from redis_follower_smoke import H, process
from replication_observability_e2e import wait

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
    commands = {
        "list": ("LREM", "{}", "0", "missing"),
        "hash": ("HSETNX", "{}", "f", "2"),
        "set": ("SREM", "{}", "missing"),
        "zset": ("ZREM", "{}", "missing"),
    }
    script = "redis.call(unpack(ARGV)); return redis.call('PERSIST', KEYS[1])"
    keys = []
    for kind, command in commands.items():
        for mode in ("multi", "script"):
            key = f"k:live:{mode}:{kind}"
            keys.append(key)
            primary.call(*fill(SEEDS[kind], key))
            primary.call("PEXPIRE", key, 600000)
            if mode == "multi":
                primary.call("MULTI")
                primary.call(*fill(command, key))
                primary.call("PERSIST", key)
                primary.call("EXEC")
            else:
                primary.call("EVAL", script, 1, key, *fill(command, key))
    synchronized(primary, replica, "live")
    compare(primary, replica, keys, "no change before PERSIST")
    primary.call("DEL", *keys)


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
    for failure in ("ended: -", "failed to apply"):
        assert failure not in log, log[-4000:]


def main():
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
                exercise_elapsed(primary, replica)
                exercise_live(primary, replica)
                exercise(primary, replica, log)
            print(f"PASS: {name}", flush=True)


if __name__ == "__main__":
    main()
