#!/usr/bin/env python3
# Copyright (C) 2026 EloqData Inc.
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#     https://www.apache.org/licenses/LICENSE-2.0
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Exercise the external follower contract against real Redis and Lavik peers."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, ExitStack
import mmap
import os
from pathlib import Path
import signal
import selectors
import threading
import socket
import subprocess
import sys
import tempfile
import time
from unittest import mock

sys.path.insert(0, str(Path(__file__).parent / "meta_integration"))
import gate_failover as F
import harness as H


class Client:
    def __init__(self, port):
        self.socket = socket.create_connection(("127.0.0.1", port), 2)
        self.socket.settimeout(15)
        self.reader = self.socket.makefile("rb")

    def call(self, *args):
        self.socket.sendall(F.encode_resp([str(a) for a in args]))
        if self.reader.peek(1)[:1] == b"%":
            self.reader.read(1)
            count = int(self.reader.readline())
            return {
                F.read_resp(self.reader): F.read_resp(self.reader) for _ in range(count)
            }
        return F.read_resp(self.reader)

    def close(self):
        self.reader.close()
        self.socket.close()


def reject(client, args, text):
    try:
        result = client.call(*args)
    except H.Failure as error:
        assert text in str(error), str(error)
    else:
        raise AssertionError(f"{args} unexpectedly returned {result}")


@contextmanager
def process(
    binary,
    directory,
    name,
    *,
    redis=False,
    extra=(),
    port=None,
    password=None,
    workers=2,
    max_memory="1G",
    metrics_port=0,
    recv_buffers=0,
):
    port = port or H.free_port()
    directory.mkdir(exist_ok=True)
    if redis:
        args = [
            binary,
            "--bind",
            "127.0.0.1",
            "--port",
            str(port),
            "--save",
            "",
            "--appendonly",
            "no",
            "--dir",
            str(directory),
            "--repl-diskless-sync",
            "no",
        ]
    else:
        data = directory / "lavik.data"
        if not data.exists():
            with data.open("wb") as file:
                os.posix_fallocate(file.fileno(), 0, 256 * 1024 * 1024)
        args = [
            binary,
            *(
                [str(directory / "lavik.conf")]
                if (directory / "lavik.conf").exists()
                else []
            ),
            "--bind",
            "127.0.0.1",
            "--port",
            str(port),
            "--threads",
            str(workers),
            "--no-pin-workers",
            "--metrics-port",
            str(metrics_port),
            "--recv-buffers-per-worker",
            str(recv_buffers),
            "--max-memory",
            max_memory,
            "--registered-buffer-mb-per-worker",
            "64",
            "--data-file",
            str(data),
            "--rdb-dir",
            str(directory),
            "--logtostderr",
        ]
    log_path = directory / f"{name}.log"
    with log_path.open("w") as log:
        child = subprocess.Popen(args + list(extra), stdout=log, stderr=log)
        client = None
        try:
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                assert child.poll() is None, log_path.read_text()
                try:
                    client = Client(port)
                    if password is not None:
                        assert client.call("AUTH", password) == "OK"
                    assert client.call("PING") == "PONG"
                    break
                except OSError:
                    if client is not None:
                        client.close()
                        client = None
                    time.sleep(0.05)
            assert client is not None, (
                "server readiness deadline expired\n" + log_path.read_text()
            )
            yield client, port, log_path
        except BaseException:
            print(log_path.read_text()[-12000:], file=sys.stderr)
            raise
        finally:
            if client:
                client.close()
            child.send_signal(signal.SIGINT) if child.poll() is None else None
            try:
                child.wait(timeout=20)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()


class Forwarder:
    """Proxy replication traffic with endpoint changes and wire faults."""

    def __init__(self, endpoint, *, keepalive_before=None):
        self.endpoint = endpoint
        self.keepalive_before = keepalive_before
        self.accepted = 0
        self.cut_after = None
        self.listener = socket.socket()
        self.listener.bind(("127.0.0.1", 0))
        self.port = self.listener.getsockname()[1]
        self.listener.listen()
        self.listener.settimeout(0.1)
        self.stopped = threading.Event()
        self.thread = threading.Thread(target=self.run)
        self.peers = []
        self.thread.start()

    def run(self):
        while not self.stopped.is_set():
            try:
                incoming, _ = self.listener.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            self.accepted += 1
            endpoint = self.endpoint(self.accepted)
            peer = threading.Thread(target=self.relay, args=(incoming, endpoint))
            self.peers.append(peer)
            peer.start()

    def relay(self, incoming, endpoint):
        with incoming:
            try:
                with (
                    socket.create_connection(("127.0.0.1", endpoint), 2) as outgoing,
                    selectors.DefaultSelector() as poll,
                ):
                    poll.register(incoming, selectors.EVENT_READ, outgoing)
                    poll.register(outgoing, selectors.EVENT_READ, incoming)
                    keepalive_before = self.keepalive_before
                    pending = b""
                    while not self.stopped.is_set():
                        for key, _ in poll.select(0.1):
                            data = key.fileobj.recv(65536)
                            if not data:
                                return
                            if key.fileobj is outgoing and keepalive_before:
                                # Redis may send bare LF pings before FULLRESYNC
                                # or while preparing its RDB. Buffer handshake
                                # lines so injection is independent of TCP chunks.
                                pending += data
                                data = b""
                                while b"\r\n" in pending:
                                    line, pending = pending.split(b"\r\n", 1)
                                    full = line.lstrip(b"\n").startswith(
                                        b"+FULLRESYNC "
                                    )
                                    if full and keepalive_before == "psync":
                                        data += b"\n\n"
                                    data += line + b"\r\n"
                                    if full:
                                        if keepalive_before == "rdb":
                                            data += b"\n\n"
                                        data += pending
                                        pending = b""
                                        keepalive_before = None
                                        break
                            if key.fileobj is outgoing and self.cut_after is not None:
                                remaining = self.cut_after
                                key.data.sendall(data[:remaining])
                                remaining -= min(len(data), remaining)
                                self.cut_after = remaining or None
                                if remaining == 0:
                                    return
                                continue
                            key.data.sendall(data)
            except OSError:
                return

    def close(self):
        self.stopped.set()
        self.listener.close()
        self.thread.join(timeout=3)
        for peer in self.peers:
            peer.join(timeout=3)


def fragmented_disconnect():
    """Keep the fault's byte boundary independent of TCP receive chunking."""
    with socket.socket() as source:
        source.bind(("127.0.0.1", 0))
        source.listen()
        source.settimeout(2)
        proxy = Forwarder(lambda _: source.getsockname()[1])
        proxy.cut_after = 5
        try:
            with socket.create_connection(("127.0.0.1", proxy.port), 2) as target:
                upstream, _ = source.accept()
                with upstream, target.makefile("rb") as reader:
                    upstream.sendall(b"ab")
                    # Observing this prefix before sending the rest forces
                    # two relay reads, regardless of packet coalescing.
                    assert reader.read(2) == b"ab"
                    upstream.sendall(b"cdefgh")
                    assert reader.read() == b"cde"
            # The cut is consumed once; a replacement connection stays usable.
            with socket.create_connection(("127.0.0.1", proxy.port), 2) as target:
                upstream, _ = source.accept()
                with upstream, target.makefile("rb") as reader:
                    upstream.sendall(b"reconnected")
                    assert reader.read(11) == b"reconnected"
        finally:
            proxy.close()


def replication_keepalives(lavik, redis, root):
    with process(redis, root / "keepalive-source", "redis", redis=True) as (
        source,
        source_port,
        _,
    ):
        source.call("SET", "snapshot-key", "snapshot-value")
        for stage in ("rdb", "psync"):
            proxy = Forwarder(lambda _: source_port, keepalive_before=stage)
            try:
                with process(lavik, root / f"keepalive-{stage}", "target") as (
                    target,
                    _,
                    _,
                ):
                    target.call("REPLICAOF", "127.0.0.1", proxy.port)
                    H.wait_until(
                        f"full sync with {stage} keepalives",
                        20,
                        lambda: target.call("GET", "snapshot-key") == "snapshot-value",
                    )
                    source.call("SET", "tail-key", stage)
                    H.wait_until(
                        f"incremental replay after {stage} keepalives",
                        10,
                        lambda: target.call("GET", "tail-key") == stage,
                    )
                    assert proxy.accepted == 1, "keepalive interrupted full sync"
            finally:
                proxy.close()


SLOW_IMPORT = "LAVIK_SLOW_REDIS_IMPORT"


def has_fault(binary, name):
    with open(binary, "rb") as file:
        with mmap.mmap(file.fileno(), 0, access=mmap.ACCESS_READ) as content:
            return content.find(name.encode()) >= 0


def slow_import(lavik, redis, root):
    """The source keeps the link while the import outlasts its repl-timeout."""
    repl_timeout = 2
    with (
        process(
            redis,
            root / "slow-redis",
            "source",
            redis=True,
            extra=("--repl-timeout", str(repl_timeout)),
        ) as (source, port, _),
        slow_redis_import(),
        process(lavik, root / "slow-target", "target") as (target, _, log),
    ):
        for index in range(60):
            source.call("SET", f"key:{index}", index)
        target.call("REPLICAOF", "127.0.0.1", port)
        # Exclude connection setup and snapshot transfer from the interval.
        H.wait_until(
            "slow import fault to fire",
            30,
            lambda: "injecting slow Redis RDB import" in log.read_text(),
        )
        started = time.monotonic()
        H.wait_until(
            "completion of the delayed import",
            30,
            lambda: "Redis PSYNC loaded RDB" in log.read_text(),
        )
        elapsed = time.monotonic() - started
        assert elapsed > repl_timeout, f"import lasted only {elapsed:.2f}s"
        H.wait_until(
            "follower online after slow import",
            10,
            lambda: "Redis PSYNC follower online" in log.read_text(),
        )
        source.call("SET", "tail", "after-import")
        H.wait_until(
            "stream after a slow import",
            10,
            lambda: target.call("GET", "tail") == "after-import",
        )
        stats = source.call("INFO", "stats")
        assert "sync_full:1\r" in stats, stats
        assert "sync_partial_ok:0\r" in stats, stats


def slow_imports_of_a_cluster(lavik, redis, root):
    """A source keeps its link while it waits for the import of another one."""
    # Hash tags for a slot of each master: 3300, 7365 and 15495.
    tags = ("{b}", "{c}", "{a}")
    slots = ((0, 5460), (5461, 10922), (10923, 16383))
    with ExitStack() as stack:
        nodes = []
        for index in range(3):
            # The default port of the bus is port + 10000, which can be too high.
            bus = H.free_port()
            options = (
                "--cluster-enabled",
                "yes",
                "--cluster-config-file",
                "nodes.conf",
            )
            options += ("--cluster-port", str(bus), "--repl-timeout", "2")
            node, port, _ = stack.enter_context(
                process(
                    redis,
                    root / f"slow-master-{index}",
                    "source",
                    redis=True,
                    extra=options,
                )
            )
            assert node.call("CLUSTER", "ADDSLOTSRANGE", *slots[index]) == "OK"
            assert node.call("CLUSTER", "SET-CONFIG-EPOCH", index + 1) == "OK"
            if nodes:
                meet = nodes[0][0].call("CLUSTER", "MEET", "127.0.0.1", port, bus)
                assert meet == "OK"
            nodes.append((node, port))
        for (node, _), tag in zip(nodes, tags):
            H.wait_until(
                "cluster of three masters",
                20,
                lambda node=node: "cluster_state:ok" in node.call("CLUSTER", "INFO"),
            )
            # The faulted import takes 100 ms per key, four seconds in all.
            for index in range(40):
                node.call("SET", f"{tag}{index}", index)
        stack.enter_context(slow_redis_import())
        target, _, log = stack.enter_context(
            process(lavik, root / "slow-cluster", "target")
        )
        # The second source waits with its snapshot. The third one joins when an
        # import runs, and waits before it receives a snapshot.
        assert target.call("REPLICAOF", "127.0.0.1", nodes[0][1]) == "OK"
        assert target.call("ADDREPLICAOF", "127.0.0.1", nodes[1][1]) == "OK"
        H.wait_until(
            "first snapshots",
            20,
            lambda: all(
                "state=online" in node.call("INFO", "replication")
                for node, _ in nodes[:2]
            ),
        )
        assert target.call("ADDREPLICAOF", "127.0.0.1", nodes[2][1]) == "OK"
        H.wait_until(
            "imports of three sources",
            60,
            lambda: log.read_text().count("Redis PSYNC follower online") >= 3,
        )
        for (node, _), tag in zip(nodes, tags):
            node.call("SET", f"{tag}tail", "after-import")
            H.wait_until(
                "stream after slow imports",
                10,
                lambda tag=tag: target.call("GET", f"{tag}tail") == "after-import",
            )
            stats = node.call("INFO", "stats")
            assert "sync_full:1\r" in stats, stats
            assert "sync_partial_ok:0\r" in stats, stats


def slow_role_change(lavik, redis, root):
    """The source hears from the follower while REPLICAOF waits for a command."""
    hold = root / "hold-get"
    settings = {
        "LAVIK_DB_OPERATION_HOLD_KEY": "held",
        "LAVIK_DB_OPERATION_HOLD_FILE": str(hold),
    }
    with (
        process(redis, root / "role-redis", "source", redis=True) as (source, port, _),
        mock.patch.dict(os.environ, settings),
        process(lavik, root / "role-target", "target") as (target, target_port, log),
        ThreadPoolExecutor(max_workers=2) as pool,
    ):
        source.call("SET", "snapshot-key", "snapshot-value")
        reader = Client(target_port)
        hold.touch()
        try:
            # The role change can end this read with an error.
            pool.submit(reader.call, "GET", "held")
            H.wait_until(
                "a command holds the database",
                10,
                lambda: "LAVIK_DB_OPERATION_HOLD_FILE" in log.read_text(),
            )
            changed = pool.submit(target.call, "REPLICAOF", "127.0.0.1", port)
            lags = []

            def heard():
                # The lag of an online replica only falls when it sends something.
                for line in source.call("INFO", "replication").splitlines():
                    if line.startswith("slave0:") and "state=online" in line:
                        lags.append(int(line.split("lag=")[1].split(",")[0]))
                return any(after < before for before, after in zip(lags, lags[1:]))

            H.wait_until("newline during the role change", 10, heard)
            assert not changed.done(), "REPLICAOF did not wait for the command"
        finally:
            hold.unlink(missing_ok=True)
        assert changed.result() == "OK"
        H.wait_until(
            "full sync after a slow role change",
            20,
            lambda: target.call("GET", "snapshot-key") == "snapshot-value",
        )
        stats = source.call("INFO", "stats")
        assert "sync_full:1\r" in stats, stats
        assert "sync_partial_ok:0\r" in stats, stats
        reader.close()


def replicated_flush_during_keys(lavik, redis, root):
    """A closed follower DB delays Redis FLUSH without breaking the PSYNC link."""
    hold = root / "hold-keys"
    with (
        process(redis, root / "flush-redis", "source", redis=True) as (source, port, _),
        mock.patch.dict(
            os.environ,
            LAVIK_KEYS_AFTER_DB_CLOSE_HOLD_FILE=str(hold),
            LAVIK_TRACE_REPLICATION_ADMISSION="1",
        ),
        process(lavik, root / "flush-target", "target") as (target, _, log),
    ):

        def replica_id():
            # A reconnect can replay the same FLUSH and leave correct data.
            # Redis assigns a new client ID even for partial resynchronization.
            replicas = source.call("CLIENT", "LIST", "TYPE", "REPLICA").splitlines()
            assert len(replicas) == 1, replicas
            return dict(field.split("=", 1) for field in replicas[0].split())["id"]

        source.call("SET", "other-db", "keep")
        target.call("REPLICAOF", "127.0.0.1", port)
        H.wait_until(
            "initial sync", 20, lambda: target.call("GET", "other-db") == "keep"
        )
        link = replica_id()
        source.call("SELECT", 1)
        for command in ("FLUSHDB", "FLUSHALL"):
            target.call("SELECT", 1)
            source.call("SET", "before", command)
            H.wait_until(
                f"write before {command}",
                10,
                lambda: target.call("GET", "before") == command,
            )
            start = len(log.read_text())
            hold.touch()
            try:
                target.socket.sendall(F.encode_resp(["KEYS", "before"]))
                H.wait_until(
                    "KEYS closed the follower database",
                    10,
                    lambda: "fault pause reached: LAVIK_KEYS_AFTER_DB_CLOSE_HOLD_FILE"
                    in log.read_text()[start:],
                )
                assert source.call(command) == "OK"

                def waiting_for_gate():
                    text = log.read_text()[start:]
                    assert "failed to apply Redis command" not in text, text
                    return f"replicated {command.lower()} waiting for database" in text

                H.wait_until(
                    f"replicated {command} reached the closed gate",
                    10,
                    waiting_for_gate,
                )
                # Outlast the five-second client admission deadline. The
                # follower must neither acknowledge the flush nor reconnect.
                assert source.call("WAIT", 1, 5500) == 0
                assert replica_id() == link
                source.call("SET", "after", command)
            finally:
                hold.unlink()
            assert F.read_resp(target.reader) == ["before"]
            assert source.call("WAIT", 1, 10000) == 1
            assert replica_id() == link
            assert target.call("GET", "before") is None
            assert target.call("GET", "after") == command
            target.call("SELECT", 0)
            assert target.call("GET", "other-db") == (
                "keep" if command == "FLUSHDB" else None
            )


def acknowledge_while_busy(lavik, redis, root):
    """The follower reports its offset without a PING from the source."""
    with (
        process(
            redis,
            root / "busy-redis",
            "source",
            redis=True,
            extra=("--repl-ping-replica-period", "3600"),
        ) as (source, port, _),
        process(lavik, root / "busy-target", "target") as (target, _, _),
    ):
        target.call("REPLICAOF", "127.0.0.1", port)

        def acknowledged():
            source.call("INCR", "counter")
            lines = source.call("INFO", "replication").splitlines()
            slave = next((x for x in lines if x.startswith("slave0:")), "offset=0")
            return int(slave.split("offset=")[1].split(",")[0])

        H.wait_until("follower is online", 20, lambda: acknowledged() > 0)
        first = acknowledged()
        H.wait_until("follower acknowledges", 20, lambda: acknowledged() > first)


@contextmanager
def slow_redis_import():
    os.environ[SLOW_IMPORT] = "1"
    try:
        yield
    finally:
        del os.environ[SLOW_IMPORT]


def unsupported_commands(lavik, redis, root):
    with (
        process(redis, root / "unsupported-redis", "source", redis=True) as (
            source,
            port,
            _,
        ),
        process(lavik, root / "unsupported-target", "target") as (target, _, log),
    ):
        source.call("SET", "before", "1")
        target.call("REPLICAOF", "127.0.0.1", port)
        H.wait_until("source online", 20, lambda: target.call("GET", "before") == "1")

        # A sharded message has no effect on the data, alone or in MULTI.
        source.call("SPUBLISH", "channel", "message")
        source.call("MULTI")
        source.call("SET", "in-multi", "1")
        source.call("SPUBLISH", "channel", "message")
        source.call("EXEC")
        source.call("SET", "after", "1")
        H.wait_until(
            "writes after SPUBLISH", 10, lambda: target.call("GET", "after") == "1"
        )
        assert target.call("GET", "in-multi") == "1"
        text = log.read_text()
        assert " ended: " not in text, text

        source.call("PFADD", "sketch", "element")
        expected = (
            "lavik_redis_source0_last_error:"
            "the Redis source sent 'PFADD', which Lavik cannot replicate"
        )
        H.wait_until(
            "status names the unsupported command",
            10,
            lambda: expected in target.call("INFO", "replication"),
        )


def changing_endpoint(lavik, redis, root, managed_port=None):
    with ExitStack() as stack:
        if managed_port is None:
            native, native_port, _ = stack.enter_context(
                process(lavik, root / "changed-native", "native")
            )
            native.call("SET", "must-not-import", "native")
        else:
            native_port = managed_port
        source, source_port, _ = stack.enter_context(
            process(redis, root / "changed-redis", "redis", redis=True)
        )
        source.call("SET", "redis-value", "redis")
        # The connection that passes PSYNC is the consumer, not a probe. Any
        # second connection reaches Lavik. Its EOF-only exporter rejects the
        # external Redis follower, which does not negotiate diskless EOF.
        proxy = Forwarder(lambda count: source_port if count == 1 else native_port)
        try:
            with process(lavik, root / "changed-online", "online") as (target, _, log):
                target.call("REPLICAOF", "127.0.0.1", proxy.port)
                H.wait_until(
                    "initial Redis endpoint online",
                    20,
                    lambda: target.call("GET", "redis-value") == "redis",
                )
                assert proxy.accepted == 1, "PSYNC connection was not reused"
                source.call("CLIENT", "KILL", "TYPE", "REPLICA")
                H.wait_until(
                    "reconnect handshake rejects unsupported endpoint",
                    15,
                    lambda: "requires REPLCONF capa eof" in log.read_text(),
                )
                assert "role:slave" in target.call("INFO", "replication")
                reject(target, ("SET", "unfenced", "wrong"), "READONLY")
                assert target.call("GET", "redis-value") == "redis"
                assert target.call("EXISTS", "must-not-import") == 0
        finally:
            proxy.close()


def interrupted_transaction(lavik, redis, root):
    with (
        process(redis, root / "tx-redis", "source", redis=True) as (source, port, _),
        process(lavik, root / "tx-target", "target") as (target, _, log),
    ):
        proxy = Forwarder(lambda _: port)
        try:
            source.call("SET", "db0-proof", "db0")
            target.call("REPLICAOF", "127.0.0.1", proxy.port)
            H.wait_until(
                "transaction source online",
                20,
                lambda: target.call("GET", "db0-proof") == "db0",
            )
            full_count = log.read_text().count("Redis FULLRESYNC completed")
            source.call("SELECT", 15)
            # Cut after MULTI/SELECT and inside a value. No part of this
            # transaction, including its DB cursor, may be acknowledged.
            proxy.cut_after = 70
            source.call("MULTI")
            source.call("SET", "large-tx", "x" * 16384)
            source.call("INCR", "once")
            source.call("EXEC")
            target.call("SELECT", 15)
            H.wait_until(
                "interrupted MULTI replay",
                20,
                lambda: target.call("GET", "once") == "1",
            )
            assert target.call("STRLEN", "large-tx") == 16384
            assert log.read_text().count("Redis FULLRESYNC completed") == full_count
            target.call("SELECT", 0)
            assert target.call("EXISTS", "once") == 0
            assert target.call("GET", "db0-proof") == "db0"
        finally:
            proxy.close()


def unavailable_startup(lavik, redis, root):
    port = H.free_port()
    with process(
        lavik,
        root / "retry-target",
        "target",
        extra=("--redis-replicaof", "127.0.0.1", str(port)),
    ) as (target, _, _):
        reject(target, ("SET", "not-authoritative", "wrong"), "LOADING")
        with process(redis, root / "late-source", "source", redis=True, port=port) as (
            source,
            _,
            _,
        ):
            source.call("SET", "late-upstream", "recovered")
            H.wait_until(
                "unavailable startup retries",
                20,
                lambda: target.call("GET", "late-upstream") == "recovered",
            )


def exercise(lavik, redis, root):
    def tomb_stats(client):
        return dict(
            line.split(":", 1)
            for line in client.call("INFO", "stats").splitlines()
            if ":" in line
        )

    with (
        process(lavik, root / "native", "native") as (native, native_port, _),
        process(lavik, root / "target", "target") as (target, _, target_log),
    ):
        assert target.call("SET", "retained", "original") == "OK"
        reject(native, ("PSYNC", "?", "-1"), "requires REPLCONF capa eof")
        reject(target, ("REPLICAOF", "127.0.0.1", native_port), "ERR")
        reject(target, ("SLAVEOF", "127.0.0.1", native_port), "ERR")
        assert target.call("GET", "retained") == "original"
        assert "role:master" in target.call("INFO", "replication")
        assert target.call("CONFIG", "SET", "tomb-raider-sleep-ms", 0) == "OK"
        assert target.call("CONFIG", "SET", "tomb-raider-interval-ms", 20) == "OK"
        assert target.call("DEFRAG", "PAUSE") == "OK"
        H.wait_until(
            "standalone primary physical maintenance",
            10,
            lambda: int(tomb_stats(target)["tomb_raider_rounds"]) > 0,
        )
        target.call("SELECT", 15)
        target.call("SET", "old-db15", "must-clear")
        target.call("SELECT", 0)
        with process(redis, root / "redis", "redis", redis=True) as (
            source,
            source_port,
            _,
        ):
            assert source.call("SELECT", 15) == "OK"
            assert source.call("SET", "baseline", "db15") == "OK"
            assert source.call("SET", "ttl", "live", "PX", 120000) == "OK"
            assert (
                source.call(
                    "FUNCTION",
                    "LOAD",
                    "#!lua name=follow\nredis.register_function{function_name='follow_value', callback=function() return 'function-value' end, flags={'no-writes'}}",
                )
                == "follow"
            )
            assert target.call("REPLICAOF", "127.0.0.1", source_port) == "OK"
            H.wait_until(
                "Redis full sync",
                30,
                lambda: "master_link_status:up" in target.call("INFO", "replication"),
            )
            assert tomb_stats(target)["tomb_raider_enabled"] == "1"
            assert tomb_stats(target)["tomb_raider_eligible"] == "1"
            assert target.call("SELECT", 15) == "OK"
            assert target.call("GET", "baseline") == "db15"
            assert target.call("EXISTS", "old-db15") == 0
            assert target.call("PTTL", "ttl") > 0
            assert target.call("FCALL_RO", "follow_value", 0) == "function-value"
            # Exercise parser-owned arguments across awaited apply, including
            # overflow bytes and reuse by the next ordinary command.
            large_value = "x" * (1024 * 1024) + "\0tail"
            assert source.call("SET", "large-online", large_value) == "OK"
            assert source.call("SET", "after-large-online", "small") == "OK"
            H.wait_until(
                "ordinary large Redis command followed by small command",
                10,
                lambda: target.call("GET", "after-large-online") == "small",
            )
            assert target.call("GET", "large-online") == large_value
            assert source.call("SET", "large-online", "reused") == "OK"
            H.wait_until(
                "ordinary Redis argument storage reuse",
                10,
                lambda: target.call("GET", "large-online") == "reused",
            )
            reaped_before = int(tomb_stats(target)["tomb_raider_reaped"])
            assert source.call("SET", "reaped-delete", "buried", "PX", 5000) == "OK"
            H.wait_until(
                "replicated expiring value before logical delete",
                10,
                lambda: target.call("GET", "reaped-delete") == "buried",
            )
            assert source.call("DEL", "reaped-delete") == 1
            # Advance this slot's ordinary append stream by a block. Defrag
            # can then retire the old value before the next successful sweep.
            padding = "x" * 4096
            for _ in range(8 * 1024 * 1024 // len(padding)):
                assert source.call("SET", "{reaped-delete}roll", padding) == "OK"
            assert target.call("DEFRAG", "RESUME") == "OK"
            H.wait_until(
                "standalone replica physically reaps replicated delete",
                20,
                lambda: int(tomb_stats(target)["tomb_raider_reaped"]) > reaped_before,
            )
            assert source.call("MULTI") == "OK"
            assert source.call("SET", "tx-a", "a") == "QUEUED"
            assert source.call("SET", "tx-b", "b") == "QUEUED"
            assert source.call("EXEC") == ["OK", "OK"]
            H.wait_until(
                "transaction replay",
                10,
                lambda: target.call("MGET", "tx-a", "tx-b") == ["a", "b"],
            )
            # The transaction follows the DEL, so that one is applied as well.
            assert target.call("GET", "reaped-delete") is None
            reject(target, ("REPLICAOF", "127.0.0.1", native_port), "ERR")
            reject(target, ("REPLICAOF", "127.0.0.1", H.free_port()), "ERR")
            assert target.call("GET", "baseline") == "db15"
            assert source.call("SET", "after-reject", "still-following") == "OK"
            H.wait_until(
                "old subscription after rejection",
                10,
                lambda: target.call("GET", "after-reject") == "still-following",
            )
            source.call("CLIENT", "KILL", "TYPE", "REPLICA")
            source.call("INCR", "exact-once")
            H.wait_until(
                "partial reconnect",
                15,
                lambda: target.call("GET", "exact-once") == "1"
                and "Redis partial resynchronization continued"
                in target_log.read_text(),
            )
            assert target.call("GET", "reaped-delete") is None
            assert target.call("REPLICAOF", "NO", "ONE") == "OK"
            assert tomb_stats(target)["tomb_raider_enabled"] == "1"
            assert tomb_stats(target)["tomb_raider_eligible"] == "1"
            promotion_round = int(tomb_stats(target)["tomb_raider_rounds"])
            H.wait_until(
                "physical maintenance survives standalone promotion",
                10,
                lambda: int(tomb_stats(target)["tomb_raider_rounds"]) > promotion_round,
            )
            assert target.call("GET", "baseline") == "db15"
    # Both startup forms must reject an unsupported handshake before replacing data.
    with process(lavik, root / "native", "native-again") as (_, native_port, _):
        for index, option in enumerate(("replicaof", "redis-replicaof")):
            (root / "target" / "lavik.conf").write_text(
                f"{option} 127.0.0.1 {native_port}\n"
            )
            with process(lavik, root / "target", f"rejected-{index}", extra=()) as (
                target,
                _,
                log,
            ):
                H.wait_until(
                    "unsupported startup upstream",
                    15,
                    lambda: "Redis replication handshake" in log.read_text(),
                )
                reject(target, ("GET", "baseline"), "LOADING")
        (root / "target" / "lavik.conf").unlink()
        with process(lavik, root / "target", "recover") as (target, _, _):
            assert target.call("SELECT", 15) == "OK"
            assert target.call("GET", "baseline") == "db15"


def managed_native_rejection(lavik, redis, root, meta, ctl):
    import gate_native_replication as N

    N.C.META, N.C.DATA, N.C.CTL = meta, lavik, ctl
    with N.pair(root, "managed-native") as (meta_node, source, _, _writer):
        N.ready(meta_node)
        port = source.redis_port
        with process(lavik, root / "managed-reject", "runtime") as (target, _, _):
            target.call("SET", "preserved", "local")
            reject(target, ("REPLICAOF", "127.0.0.1", port), "ERR")
            assert target.call("GET", "preserved") == "local"
        with process(
            lavik,
            root / "managed-reject",
            "startup",
            extra=("--redis-replicaof", "127.0.0.1", str(port)),
        ) as (target, _, log):
            H.wait_until(
                "managed endpoint handshake rejected",
                15,
                lambda: "Redis replication handshake" in log.read_text(),
            )
            reject(target, ("GET", "preserved"), "LOADING")
        directory = root / "managed-endpoint"
        directory.mkdir()
        changing_endpoint(lavik, redis, directory, managed_port=port)


def mode_contract(lavik, root):
    for args, expected in [
        (("--client-mode", "cluster"), "removed"),
        (("--meta-managed", "yes"), "removed"),
        (("--client-mode", "bogus"), "removed"),
        (("--meta-managed", "maybe"), "removed"),
        (("--cluster-enabled",), "not expected"),
    ]:
        absent = root / "must-not-create.data"
        result = subprocess.run(
            [lavik, *args, "--data-file", str(absent)],
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert result.returncode != 0, result
        assert expected in result.stdout + result.stderr, result
        assert not absent.exists()
    for directive in ("client-mode single", "meta-managed no"):
        config = root / "legacy.conf"
        config.write_text(directive + "\n")
        result = subprocess.run(
            [lavik, str(config)], capture_output=True, text=True, timeout=10
        )
        assert result.returncode != 0 and "removed" in result.stdout + result.stderr, (
            result
        )
    with process(lavik, root / "standalone-mode", "mode") as (client, _, _):
        for version in (2, 3):
            hello = client.call("HELLO", version)
            if isinstance(hello, list):
                hello = dict(zip(hello[::2], hello[1::2]))
            assert hello["mode"] == "standalone"
            assert "redis_mode:standalone" in client.call("INFO", "server")
            assert "cluster_enabled:0" in client.call("INFO", "cluster")
        assert client.call("SELECT", 15) == "OK"
        assert client.call("SET", "value", "db15") == "OK"


def authenticated_startup(lavik, redis, root):
    # Reuse a real server for both supported startup spellings and explicit CLI.
    with process(
        redis,
        root / "auth-source",
        "source",
        redis=True,
        extra=("--requirepass", "source-secret"),
        password="source-secret",
    ) as (source, port, _):
        source.call("SET", "authenticated", "baseline")
        # Identity reporting is optional: replication users need not gain INFO.
        source.call("ACL", "SETUSER", "default", "-info")
        for index, spelling in enumerate(("replicaof", "redis-replicaof", "cli")):
            directory = root / f"auth-target-{index}"
            directory.mkdir()
            config = "masterauth source-secret\n"
            if spelling != "cli":
                config += f"{spelling} 127.0.0.1 {port}\n"
            (directory / "lavik.conf").write_text(config)
            extra = (
                ("--redis-replicaof", "127.0.0.1", str(port))
                if spelling == "cli"
                else ()
            )
            with process(lavik, directory, "target", extra=extra) as (target, _, _):
                H.wait_until(
                    "authenticated startup full sync",
                    30,
                    lambda: target.call("GET", "authenticated") == "baseline",
                )
                with process(
                    redis,
                    root / f"bad-auth-{index}",
                    "bad-auth",
                    redis=True,
                    extra=("--requirepass", "different-secret"),
                    password="different-secret",
                ) as (_, bad_port, _):
                    reject(target, ("REPLICAOF", "127.0.0.1", bad_port), "ERR")
                source.call("SET", "auth-tail", str(index))
                H.wait_until(
                    "subscription survives authentication error",
                    10,
                    lambda: target.call("GET", "auth-tail") == str(index),
                )


if __name__ == "__main__":
    fragmented_disconnect()
    with tempfile.TemporaryDirectory(
        prefix="lavik-redis-follower-", dir=os.environ.get("LAVIK_TEST_DATA_DIR")
    ) as directory:
        mode_contract(sys.argv[1], Path(directory))
        exercise(sys.argv[1], sys.argv[2], Path(directory))
        authenticated_startup(sys.argv[1], sys.argv[2], Path(directory))
        replication_keepalives(sys.argv[1], sys.argv[2], Path(directory))
        # Direct script invocations may not have CTest's build setting.
        faults = os.environ.get("LAVIK_TEST_FAULTS_AVAILABLE")
        if faults == "1" or (faults is None and has_fault(sys.argv[1], SLOW_IMPORT)):
            replicated_flush_during_keys(sys.argv[1], sys.argv[2], Path(directory))
            slow_import(sys.argv[1], sys.argv[2], Path(directory))
            slow_imports_of_a_cluster(sys.argv[1], sys.argv[2], Path(directory))
            slow_role_change(sys.argv[1], sys.argv[2], Path(directory))
        else:
            print(
                "SKIP: Redis FLUSH contention, slow imports and role change require test faults",
                flush=True,
            )
        acknowledge_while_busy(sys.argv[1], sys.argv[2], Path(directory))
        unsupported_commands(sys.argv[1], sys.argv[2], Path(directory))
        changing_endpoint(sys.argv[1], sys.argv[2], Path(directory))
        if len(sys.argv) >= 5:
            managed_native_rejection(
                sys.argv[1], sys.argv[2], Path(directory), sys.argv[3], sys.argv[4]
            )
        interrupted_transaction(sys.argv[1], sys.argv[2], Path(directory))
        unavailable_startup(sys.argv[1], sys.argv[2], Path(directory))
    print("Redis follower checks passed")
