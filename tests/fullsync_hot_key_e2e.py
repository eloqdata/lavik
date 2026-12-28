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

"""Bring a new replica online while clients never stop writing.

A large value has no replayable command during a full synchronization, so its
effects are sent as the whole value. Commands for small values can arrive faster
than the replica replays them. In both cases the replica must come online while
the writers are still running, and must then hold exactly what the source holds.
"""

import os
from pathlib import Path
import sys
import tempfile
import threading
import time

from redis_follower_smoke import F, H, Client, process
from replication_observability_e2e import info, wait

FIELDS = 1000
FILLER = "v" * 20
SPREAD_KEYS = 2000
WORKERS = 4
PIPELINE = 50
# A release build needs a few seconds, a debug build on a busy machine up to a
# minute. Without a bound on the cost of a hot key it takes many minutes, or lasts
# until the writes stop.
ONLINE_DEADLINE_SECONDS = 120


class Writer(threading.Thread):
    """Calls `write(client, count)` in a loop until it is stopped."""

    def __init__(self, port, write):
        super().__init__()
        self.client = Client(port)
        self.write = write
        self.stopped = threading.Event()
        self.writes = 0
        self.error = None

    def run(self):
        try:
            while not self.stopped.is_set():
                self.write(self.client, self.writes)
                self.writes += 1
        except Exception as error:
            self.error = error
        finally:
            self.client.close()


def snapshot(client, databases=(0,)):
    """Returns type, expiry and value of every key."""
    result = {}
    for database in databases:
        client.call("SELECT", database)
        cursor = "0"
        while True:
            cursor, keys = client.call("SCAN", cursor, "COUNT", 500)
            for key in keys:
                kind = client.call("TYPE", key)
                read = {
                    "string": ("GET", key),
                    "list": ("LRANGE", key, 0, -1),
                    "set": ("SMEMBERS", key),
                    "hash": ("HGETALL", key),
                    "zset": ("ZRANGE", key, 0, -1, "WITHSCORES"),
                }.get(kind)
                if read is None:  # Expired after SCAN returned it.
                    continue
                value = client.call(*read)
                if kind == "set":
                    value = sorted(value)
                elif kind == "hash":
                    value = sorted(zip(value[::2], value[1::2]))
                expiry = client.call("PEXPIRETIME", key)
                result[database, key] = (kind, expiry, value)
            if cursor == "0":
                break
    client.call("SELECT", databases[0])
    return result


def compare(name, source, target, databases=(0,)):
    """Checks that the replica holds what the source holds once writes stopped."""
    # WAIT covers what was written before the last write of its own connection.
    source.call("SET", "last write", name)
    wait(
        f"{name}: the replica did not catch up",
        lambda: source.call("WAIT", 1, 1000) == 1,
        120,
    )
    expected, actual = snapshot(source, databases), snapshot(target, databases)
    different = [
        key
        for key in expected.keys() | actual.keys()
        if expected.get(key) != actual.get(key)
    ]
    assert not different, f"{name}: replica differs in {different[:20]}"


def fill(client, command, member):
    for start in range(0, FIELDS, 250):
        client.call(
            command,
            f"hot:{command}",
            *(arg for i in range(start, start + 250) for arg in member(i)),
        )


def create(client):
    fill(client, "HSET", lambda i: (f"f{i}", FILLER))
    fill(client, "ZADD", lambda i: (i, f"m{i}{FILLER}"))
    fill(client, "RPUSH", lambda i: (FILLER,))
    fill(client, "SADD", lambda i: (f"m{i}{FILLER}",))
    client.call("SET", "hot:SET", FILLER * FIELDS)
    for i in range(SPREAD_KEYS):
        client.call("SET", f"spread:{i}", FILLER)
    client.call("SELECT", 3)
    fill(client, "HSET", lambda i: (f"f{i}", FILLER))
    client.call("SELECT", 0)


def recreate(client, i):
    """Changes the type and the expiry of one key, and removes it now and then."""
    # Every write is a whole collection. Without a pause the log for the replica
    # can outgrow the memory budget of the source on a busy machine.
    time.sleep(0.002)
    client.call("DEL", "hot:type")
    if i % 3 == 0:
        client.call("RPUSH", "hot:type", *([FILLER] * FIELDS))
    elif i % 3 == 1:
        client.call(
            "HSET", "hot:type", *(a for j in range(FIELDS) for a in (f"f{j}", i))
        )
        client.call("PEXPIRE", "hot:type", 3600000 + i)
    if i % 7 == 0:
        client.call("SET", "hot:type", i, "PX", 1)


def execute(client):
    """Runs EXEC, which can be refused at the cut of a full synchronization."""
    try:
        client.call("EXEC")
    except H.Failure as error:
        # The database closed again after EXEC had waited for it.
        if not str(error).startswith("TRYAGAIN"):
            raise


def transaction(client, i):
    client.call("MULTI")
    client.call("HSET", "hot:HSET", f"f{i % FIELDS}", i)
    client.call("SET", f"side:{i % 50}", i)
    client.call("MSET", "side:a", i, "side:b", i)
    execute(client)


def many_keys(client, i):
    """Changes more keys than the source can send as values in the same time."""
    start = i * 200 % SPREAD_KEYS
    client.call(
        "MSET", *(a for j in range(200) for a in (f"spread:{start + j}", f"{i}:{j}"))
    )


def hash_field(client, i):
    client.call("HSET", "hot:HSET", f"f{i % FIELDS}", i)


def other_database(client, i):
    if i == 0:
        client.call("SELECT", 3)
    client.call("HSET", "hot:HSET", f"f{i % FIELDS}", i)


def other_types(client, i):
    client.call("ZINCRBY", "hot:ZADD", 1, f"m{i % 9}{FILLER}")
    client.call("LSET", "hot:RPUSH", i % FIELDS, i)
    client.call(*(("SADD", "hot:SADD", i), ("SPOP", "hot:SADD"))[i % 2])
    client.call("SETRANGE", "hot:SET", i % FIELDS, i)


def pipeline(client, commands):
    """Sends all commands before it reads the first reply."""
    client.socket.sendall(b"".join(F.encode_resp(command) for command in commands))
    for _ in commands:
        F.read_resp(client.reader)


def counter(client, i):
    pipeline(client, [("INCR", "hot:INCR")] * PIPELINE)


def spread(client, i):
    first = i * PIPELINE
    pipeline(
        client,
        [
            ("APPEND", f"spread:{n * 7919 % SPREAD_KEYS}", str(n % 10))
            for n in range(first, first + PIPELINE)
        ],
    )


# Each case is one full synchronization. Its scan of all partitions takes most of
# the time, so there are few cases with many writers. Values and commands are
# apart, because each of them alone can keep the replica from coming online.
CASES = {
    # Several writers of one key also keep it changing while the scan waits for
    # its first copy to be acknowledged.
    "large values": [hash_field] * 3
    + [other_types] * 2
    + [recreate, transaction, transaction, other_database],
    "commands for small values": [counter, counter, spread, spread],
    "many keys at once": [many_keys] * 4,
}


def main():
    with tempfile.TemporaryDirectory(
        prefix="lavik-fullsync-hot-key-", dir=os.environ.get("LAVIK_TEST_DATA_DIR")
    ) as directory:
        root = Path(directory)
        with process(sys.argv[1], root / "source", "source", workers=WORKERS) as (
            source,
            port,
            _,
        ):
            create(source)
            for number, (name, writes) in enumerate(CASES.items()):
                target_name = f"target-{number}"
                with process(
                    sys.argv[1], root / target_name, target_name, workers=WORKERS
                ) as (target, _, _):
                    target.call("READONLY")
                    writers = [Writer(port, write) for write in writes]
                    try:
                        for writer in writers:
                            writer.start()
                        time.sleep(0.2)
                        before = [writer.writes for writer in writers]
                        started = time.monotonic()
                        target.call("LAVIK.REPLICAOF", "127.0.0.1", port)
                        wait(
                            f"{name}: the replica did not come online during writes",
                            lambda: info(target)["master_link_status"] == "up",
                            ONLINE_DEADLINE_SECONDS,
                        )
                        elapsed = time.monotonic() - started
                        # The writes that follow must also reach the replica.
                        time.sleep(0.2)
                        after = [writer.writes for writer in writers]
                    finally:
                        for writer in writers:
                            writer.stopped.set()
                        for writer in writers:
                            if writer.ident is not None:
                                writer.join()
                    assert all(w.error is None for w in writers), [
                        w.error for w in writers
                    ]
                    assert all(a > b for a, b in zip(after, before)), (before, after)
                    compare(name, source, target, (0, 3))
                print(
                    f"PASS: {name}: online after {elapsed:.1f}s, "
                    f"{sum(after) - sum(before)} writes meanwhile",
                    flush=True,
                )


if __name__ == "__main__":
    main()
