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

"""Change small keys whose first copy was read but not sent yet.

The first copies of one partition travel to a new replica together. All keys
here are in one partition, so a write often finds its key between the read and
the send. Every command needs the old value, and a deleted key must stay away.
"""

from pathlib import Path
import random
import sys
import tempfile
import threading
import time

from redis_follower_smoke import Client, process
from replication_observability_e2e import info, wait

KEYS = 5000
WRITERS = 2
SYNCS = 3
# Each group is (key prefix, commands that create it, a command that changes it).
GROUPS = [
    ("counter", lambda k: ("SET", k, 1000), lambda k: ("INCR", k)),
    ("string", lambda k: ("SET", k, "first"), lambda k: ("APPEND", k, "+")),
    ("hash", lambda k: ("HSET", k, "a", 7, "n", 0), lambda k: ("HINCRBY", k, "n", 1)),
    ("list", lambda k: ("RPUSH", k, *range(8)), lambda k: ("LPOP", k)),
    ("deleted", lambda k: ("SET", k, "first"), lambda k: ("DEL", k)),
]
READ = {"string": ("GET",), "hash": ("HGETALL",), "list": ("LRANGE", 0, -1)}


def group_and_key(i):
    group = GROUPS[i % len(GROUPS)]
    return group, f"{{one}}{group[0]}:{i}"


def write(port, seed, stop, errors):
    chosen = random.Random(seed)
    try:
        client = Client(port)
        while not stop.is_set():
            (_, _, change), key = group_and_key(chosen.randrange(KEYS))
            client.call(*change(key))
            # Faster writers would fill the queue, and then the scan waits.
            time.sleep(0.001)
    except BaseException as error:
        errors.append(error)


def snapshot(client):
    result = {}
    for i in range(KEYS):
        _, key = group_and_key(i)
        kind = client.call("TYPE", key)
        if kind == "none":
            result[key] = None
            continue
        name, *arguments = READ[kind]
        value = client.call(name, key, *arguments)
        # The order of hash fields is not part of the value.
        result[key] = sorted(zip(value[::2], value[1::2])) if kind == "hash" else value
    return result


def main():
    binary = Path(sys.argv[1])
    with tempfile.TemporaryDirectory(prefix="lavik-first-copy-") as directory:
        root = Path(directory)
        for number in range(SYNCS):
            with (
                process(binary, root / f"source{number}", "source") as (
                    source,
                    port,
                    _,
                ),
                process(binary, root / f"target{number}", "target") as (target, _, _),
            ):
                for i in range(KEYS):
                    (_, create, _), key = group_and_key(i)
                    source.call(*create(key))
                stop = threading.Event()
                errors = []
                writers = [
                    threading.Thread(target=write, args=(port, seed, stop, errors))
                    for seed in range(WRITERS)
                ]
                for writer in writers:
                    writer.start()
                try:
                    target.call("LAVIK.REPLICAOF", "127.0.0.1", port)
                    wait(
                        "the replica did not come online",
                        lambda: info(target).get("master_link_status") == "up",
                        60,
                    )
                finally:
                    stop.set()
                    for writer in writers:
                        writer.join()
                assert not errors, errors
                # WAIT covers what was written before the last write of its own
                # connection.
                source.call("SET", "last write", number)
                wait(
                    "the replica did not catch up",
                    lambda: source.call("WAIT", 1, 1000) == 1,
                    60,
                )
                target.call("READONLY")
                expected, actual = snapshot(source), snapshot(target)
                different = [key for key in expected if expected[key] != actual[key]]
                assert not different, (
                    f"sync {number}: {len(different)} keys differ",
                    [(key, expected[key], actual[key]) for key in different[:5]],
                )
                print(f"PASS: sync {number}", flush=True)


if __name__ == "__main__":
    main()
