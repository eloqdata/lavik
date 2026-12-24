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

"""Serve clients while a new replica does not answer at the full-sync cut.

The source stops all commands for the cut. Writes that came shortly before it are
still on the way to the replica then. A frozen replica must not keep the source
stopped, and it must still get exactly the state of the cut and what follows.
"""

import binascii
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import signal
import sys
import tempfile
import time

from fullsync_hot_key_e2e import FIELDS, FILLER, Writer, compare
from redis_follower_smoke import Client, F, H, process
from replication_observability_e2e import faults, info, wait

HOLD = "LAVIK_FULL_SOURCE_CUT_HOLD_FILE"
CATALOG_PAUSE = "LAVIK_REPLICATION_PAUSE_FULLSYNC_BEFORE_CATALOG_ACK_MS"
SHORT_MILLISECONDS = 300


def large(client, i):
    client.call("HSET", "large", f"f{i % FIELDS}", i)


def small(client, i):
    client.call("INCR", f"counter:{i % 500}")
    client.call("APPEND", f"string:{i % 7}", i % 10)
    client.call("SET", f"short:{i % 50}", i, "PX", SHORT_MILLISECONDS)


def transaction(client, i):
    client.call("MULTI")
    client.call("HINCRBY", "large", "count", 1)
    client.call("SET", f"exec:{i % 50}", i)
    client.call("DEL", f"exec:{(i + 25) % 50}")
    try:
        client.call("EXEC")
    except H.Failure as error:
        # EXEC does not wait for a database that FLUSHDB holds.
        if not str(error).startswith("TRYAGAIN"):
            raise


def run(binary, root, name, flush):
    hold = root / f"{name}.hold"
    hold.touch()
    with (
        faults(**{HOLD: str(hold)}),
        process(binary, root / f"{name}-source", "source") as (source, port, log),
        process(binary, root / f"{name}-target", "target") as (target, _, _),
    ):
        source.call(
            "HSET", "large", *(a for i in range(FIELDS) for a in (f"f{i}", FILLER))
        )
        for i in range(2000):
            source.call("SET", f"cold:{i}", i)
        target.call("READONLY")
        server = target.call("INFO", "server").splitlines()
        pid = int(next(x for x in server if x.startswith("process_id:"))[11:])
        writers = [Writer(port, write) for write in (large, small, transaction)]
        try:
            for writer in writers:
                writer.start()
            target.call("LAVIK.REPLICAOF", "127.0.0.1", port)
            wait(
                f"{name}: the full synchronization did not reach its cut",
                lambda: f"fault pause reached: {HOLD}" in log.read_text(),
                120,
            )
            os.kill(pid, signal.SIGSTOP)
            # The threads stop only when they return from the kernel.
            os.waitid(os.P_PID, pid, os.WSTOPPED)
            try:
                hold.unlink()
                started = time.monotonic()
                source.call("SET", "after the cut", 1)
                stalled = time.monotonic() - started
                # The target is still frozen. Change the same keys again, so that
                # it gets both the state of the cut and the newer writes.
                before = [writer.writes for writer in writers]
                time.sleep(0.5)
                if flush:
                    source.call("FLUSHDB")
                    time.sleep(0.2)
                after = [writer.writes for writer in writers]
            finally:
                os.kill(pid, signal.SIGCONT)
            assert all(a > b for a, b in zip(after, before)), (before, after)
            wait(
                f"{name}: the replica did not come online",
                lambda: info(target)["master_link_status"] == "up",
                120,
            )
            time.sleep(0.2)
        finally:
            for writer in writers:
                writer.stopped.set()
            for writer in writers:
                if writer.ident is not None:
                    writer.join()
        assert all(w.error is None for w in writers), [w.error for w in writers]
        time.sleep(2 * SHORT_MILLISECONDS / 1000)
        compare(name, source, target)
        print(f"PASS: {name}: served after {stalled * 1000:.0f} ms", flush=True)


def run_uneven(binary, root):
    """One flow has nothing to send after the cut, the other takes long.

    The target answers the cuts together, so the first flow waits longer than a
    flow may go without progress. The session as a whole does make progress.
    """
    # Two pauses of 5 s each, one before the first byte and one between chunks.
    # With two workers, an odd slot belongs to the second flow.
    slow = next(
        key
        for key in (f"slow:{i}" for i in range(100))
        if binascii.crc_hqx(key.encode(), 0) % 2
    )
    with (
        faults(
            LAVIK_PAUSE_FULLSYNC_COLLECTION_SCAN_KEY=slow,
            LAVIK_PAUSE_FULLSYNC_COLLECTION_CHUNK_KEY=slow,
        ),
        process(binary, root / "uneven-source", "source") as (source, port, log),
        process(binary, root / "uneven-target", "target") as (target, _, _),
    ):
        source.call("CONFIG", "SET", "replication-fullsync-stall-timeout-seconds", 8)
        for i in range(5):
            fields = (a for j in range(200) for a in (f"f{i}:{j}", "v" * 3000))
            source.call("HSET", slow, *fields)
        target.call("READONLY")

        def write(client, i):
            client.call("HSET", slow, "count", i)
            # The target replays the writes of ten seconds one by one later.
            time.sleep(0.01)

        writer = Writer(port, write)
        try:
            target.call("LAVIK.REPLICAOF", "127.0.0.1", port)
            wait(
                "uneven: the first copy was not sent",
                lambda: "paused full-sync collection chunk" in log.read_text(),
                60,
            )
            writer.start()
            wait(
                "uneven: the replica did not come online",
                lambda: info(target)["master_link_status"] == "up"
                or "made no full-sync progress" in log.read_text(),
                180,
            )
        finally:
            writer.stopped.set()
            if writer.ident is not None:
                writer.join()
        assert writer.error is None, writer.error
        assert "made no full-sync progress" not in log.read_text(), (
            "uneven: a flow that waited for its peer counted as stalled"
        )
        compare("uneven", source, target)
        print("PASS: uneven", flush=True)


def run_publish(binary, root):
    """A message arrives while the cut holds the command gates.

    PUBLISH passes no gate, and no snapshot holds the message. It must reach the
    subscribers of the replica exactly once, like the messages after the cut.
    """
    # Only the first flow reads the function catalog, where the cut pauses here.
    # With two workers, it owns the even slots.
    channel = next(
        name
        for name in (f"channel:{i}" for i in range(100))
        if binascii.crc_hqx(name.encode(), 0) % 2 == 0
    )
    with (
        faults(**{CATALOG_PAUSE: "5000"}),
        process(binary, root / "publish-source", "source") as (source, port, log),
        process(binary, root / "publish-target", "target") as (
            target,
            target_port,
            _,
        ),
    ):
        source.call("SET", "key", "value")
        target.call("LAVIK.REPLICAOF", "127.0.0.1", port)
        wait(
            "publish: the full synchronization did not reach its cut",
            lambda: "holds command gates before catalog" in log.read_text(),
            60,
        )
        subscriber = Client(target_port)
        try:
            reply = subscriber.call("SUBSCRIBE", channel)
            assert reply == ["subscribe", channel, 1], reply
            source.call("PUBLISH", channel, "during the cut")
            wait(
                "publish: the replica did not come online",
                lambda: info(target)["master_link_status"] == "up",
                60,
            )
            source.call("PUBLISH", channel, "after the cut")
            for text in ("during the cut", "after the cut"):
                message = F.read_resp(subscriber.reader)
                assert message == ["message", channel, text], message
        finally:
            subscriber.close()
        print("PASS: publish", flush=True)


def run_reserved(binary, root):
    """A write waits at the cut and has reserved more than the publisher queue.

    The cut must still put its fence into that queue, because only the end of the
    cut lets the write go on and give its reservation back.
    """
    hold = root / "reserved.hold"
    hold.touch()
    value = "v" * (3 * 512 * 1024)
    with (
        faults(**{HOLD: str(hold)}),
        process(
            binary,
            root / "reserved-source",
            "source",
            extra=("--replication-publish-queue-mb-per-worker", "1"),
        ) as (source, port, log),
        process(binary, root / "reserved-target", "target") as (target, _, _),
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        target.call("READONLY")
        target.call("LAVIK.REPLICAOF", "127.0.0.1", port)
        wait(
            "reserved: the full synchronization did not reach its cut",
            lambda: f"fault pause reached: {HOLD}" in log.read_text(),
            120,
        )
        # The client gives up after 15 seconds.
        write = pool.submit(source.call, "SET", "large", value)
        time.sleep(0.5)
        assert not write.done(), "the cut did not stop the write"
        hold.unlink()
        assert write.result() == "OK"
        wait(
            "reserved: the replica did not get the write",
            lambda: info(target)["master_link_status"] == "up"
            and target.call("GET", "large") == value,
            60,
        )
        print("PASS: reserved", flush=True)


def main():
    binary = sys.argv[1]
    if HOLD.encode() not in Path(binary).read_bytes():
        print("SKIP: this binary has no fault hooks")
        sys.exit(77)
    with tempfile.TemporaryDirectory(
        prefix="lavik-fullsync-cut-", dir=os.environ.get("LAVIK_TEST_DATA_DIR")
    ) as directory:
        for name, flush in (("frozen", False), ("flushed", True)):
            run(binary, Path(directory), name, flush)
        run_uneven(binary, Path(directory))
        run_publish(binary, Path(directory))
        run_reserved(binary, Path(directory))


if __name__ == "__main__":
    main()
