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

"""What a replica does with a write over two flows when the link breaks inside it.

The proxy holds back one flow, so the replica knows only one half of the write
when the link breaks. It has applied nothing of it, so it must continue where it
stopped, without a full sync.

If the write has arrived completely and its apply then fails, the replica may
have applied a part of it. It must not continue, although no flow is left to
read the result.
"""

import mmap
import os
from pathlib import Path
import re
import socket
import sys
import tempfile
import threading
import time

from redis_follower_smoke import H, process
from replication_observability_e2e import faults, info, wait


class FlowProxy:
    """Forwards replication connections and can hold what one flow receives."""

    def __init__(self, port):
        self.upstream = port
        self.held = threading.Event()
        self.lock = threading.Lock()
        self.links = []
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.port = self.listener.getsockname()[1]
        threading.Thread(target=self.accept, daemon=True).start()

    def accept(self):
        while True:
            try:
                target, _ = self.listener.accept()
            except OSError:
                return
            source = socket.create_connection(("127.0.0.1", self.upstream), 5)
            source.settimeout(None)
            link = {"sockets": (target, source), "request": b"", "cut": False}
            with self.lock:
                self.links.append(link)
            for pump in (self.requests, self.replies):
                threading.Thread(target=pump, args=(link,), daemon=True).start()

    def requests(self, link):
        target, source = link["sockets"]
        try:
            while data := target.recv(65536):
                link["request"] = (link["request"] + data)[:4096]
                source.sendall(data)
        except OSError:
            pass
        self.close_link(link)

    def replies(self, link):
        target, source = link["sockets"]
        try:
            while data := source.recv(65536):
                # LVFLOW version session flow ...
                flow = re.search(
                    rb"LVFLOW\r\n\$\d+\r\n\S+\r\n\$\d+\r\n\d+\r\n\$\d+\r\n1\r\n",
                    link["request"],
                )
                while flow and self.held.is_set() and not link["cut"]:
                    time.sleep(0.01)
                if link["cut"]:
                    return
                target.sendall(data)
        except OSError:
            pass
        self.close_link(link)

    @staticmethod
    def close_link(link):
        link["cut"] = True
        for end in link["sockets"]:
            try:
                end.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def cut(self):
        with self.lock:
            links, self.links = self.links, []
        for link in links:
            self.close_link(link)

    def close(self):
        self.listener.close()
        self.cut()


def read(client, key):
    try:
        return client.call("GET", key)
    except H.Failure as error:  # LOADING, if the replica gave up its copy
        return str(error)


FAIL = "LAVIK_REPLICATION_FAIL_TRANSACTION_AFTER_CANCEL"
# The replica logs which parts of a write have arrived.
OBSERVE = {
    "LAVIK_REPLICATION_OBSERVE_TRANSACTION_ARRIVAL": "1",
    "LAVIK_FLUSH_OBSERVE_PARTIAL_BARRIER": "1",
}


def has_fault(binary):
    with open(binary, "rb") as file:
        with mmap.mmap(file.fileno(), 0, access=mmap.ACCESS_READ) as content:
            return content.find(FAIL.encode()) >= 0


def check(binary, root, write, before, probe, half):
    """write is an event of both flows, probe a key and its value afterwards.

    before has the values that the replica must still return while one of the
    two flows is held back. half is what the replica logs when it knows only
    one half of the write.
    """
    root.mkdir()
    with process(binary, root / "source", "source") as (source, port, source_log):
        with (
            faults(**OBSERVE),
            process(binary, root / "replica", "replica") as (replica, _, replica_log),
        ):
            proxy = FlowProxy(port)
            try:
                for i in range(8):
                    assert source.call("SET", f"before:{i}", i) == "OK"
                assert replica.call("READONLY") == "OK"
                assert replica.call("LAVIK.REPLICAOF", "127.0.0.1", proxy.port) == "OK"
                wait(
                    "replica did not attach",
                    lambda: info(replica).get("master_link_status") == "up",
                )
                # A flow without any event has no cursor to continue from.
                for i in range(16):
                    assert source.call("SET", f"cursor:{i}", i) == "OK"
                assert source.call("WAIT", 1, 10000) == 1
                full = source_log.read_text().count("selected=FULL")
                assert full > 0

                proxy.held.set()
                assert source.call(*write) == "OK"
                if has_fault(binary):
                    wait(
                        "replica did not receive one half of the write",
                        lambda: half in replica_log.read_text(),
                    )
                else:
                    time.sleep(0.5)  # a release binary does not log the arrival
                for key, value in before.items():
                    assert replica.call("GET", key) == value, f"applied {key} early"
                proxy.cut()
                proxy.held.clear()

                wait(
                    "replica did not apply the write after the link came back",
                    lambda: read(replica, probe[0]) == probe[1],
                )
                assert source.call("WAIT", 1, 10000) == 1
                assert "selected=CONTINUE" in source_log.read_text()
                assert source_log.read_text().count("selected=FULL") == full
                assert "invalidated native replication" not in replica_log.read_text()
            finally:
                proxy.close()


def check_failed_apply(binary, root):
    """The first MSET is paused, the second fails after the link is gone."""
    root.mkdir()
    with (
        faults(**OBSERVE, **{FAIL: "1"}),
        process(binary, root / "source", "source") as (source, port, source_log),
        process(binary, root / "replica", "replica") as (replica, _, replica_log),
    ):
        proxy = FlowProxy(port)
        try:
            assert replica.call("READONLY") == "OK"
            assert replica.call("LAVIK.REPLICAOF", "127.0.0.1", proxy.port) == "OK"
            wait(
                "replica did not attach",
                lambda: info(replica).get("master_link_status") == "up",
            )
            for i in range(16):
                assert source.call("SET", f"cursor:{i}", i) == "OK"
            assert source.call("WAIT", 1, 10000) == 1
            for value in ("first", "second"):
                keys = [item for i in range(16) for item in (f"after:{i}", value)]
                assert source.call("MSET", *keys) == "OK"
            wait(
                "replica did not reach the paused write",
                lambda: "transaction waiting for session cancellation"
                in replica_log.read_text(),
            )
            # The second write only fails after the cut if its apply waits by then.
            wait(
                "replica did not receive the second write",
                lambda: replica_log.read_text().count("arrived=2/2") == 2,
            )
            failure = "injecting transaction apply failure after session cancellation"
            assert failure not in replica_log.read_text()
            proxy.cut()
            wait(
                "second apply did not fail after the replica cancelled the session",
                lambda: failure in replica_log.read_text(),
            )
            wait(
                "replica did not get a new copy",
                lambda: read(replica, "after:0") == "second",
            )
            assert source.call("WAIT", 1, 10000) == 1
            assert "invalidated native replication" in replica_log.read_text()
            assert "selected=CONTINUE" not in source_log.read_text()
        finally:
            proxy.close()


def main():
    with tempfile.TemporaryDirectory(
        prefix="lavik-transaction-cut-", dir=os.environ.get("LAVIK_TEST_DATA_DIR")
    ) as directory:
        keys = [item for i in range(16) for item in (f"after:{i}", "new")]
        check(
            sys.argv[1],
            Path(directory) / "mset",
            ("MSET", *keys),
            {f"after:{i}": None for i in range(16)},
            ("after:0", "new"),
            "arrived=1/2",
        )
        print("PASS: link cut inside an MSET over two flows", flush=True)
        check(
            sys.argv[1],
            Path(directory) / "flush",
            ("FLUSHALL",),
            {f"before:{i}": str(i) for i in range(8)},
            ("before:0", None),
            "partial FLUSH barrier received",
        )
        print("PASS: link cut inside a FLUSHALL barrier", flush=True)
        if has_fault(sys.argv[1]):
            check_failed_apply(sys.argv[1], Path(directory) / "failed")
            print("PASS: apply failed after the link was cut", flush=True)


if __name__ == "__main__":
    main()
