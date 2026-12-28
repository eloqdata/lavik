#!/usr/bin/env python3
# Copyright (C) 2026 EloqData Inc.
# SPDX-License-Identifier: Apache-2.0
"""Check that a running server repeats failed archive requests where it is safe.

A minimal S3 service in this process fails chosen requests. It answers with an
HTTP status, or closes the connection without an answer. Such a request can
still take effect later.
"""

import hashlib
import os
import re
import sys
import struct
import subprocess
import tempfile
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, quote, unquote, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from redis_follower_smoke import H, process

DROP = "close without an answer"
LOST = "take effect, close without an answer"
OTHER_WRITER = "another writer refreshes CURRENT before readback"
LATE = "close without an answer, take effect when the test releases it"

# Keys of the archive, after "blocks/<generation>/".
FRAGMENT = r"^blocks/[^/]+/\d+/\d+/\d+/\d+$"
TOMB = "/tomb/"
PAGE = r"/meta/\d+/\d+(?: if-match)?$"
LISTING = "^$"
# Added to the key of a request with If-Match.
CONDITIONAL = " if-match"
LIBRARY = "#!lua name=lib\nredis.register_function('f', function() return {} end)"


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def log_message(self, *args):
        pass

    def answer(self, status, body=b"", headers=()):
        self.send_response(status)
        for name, value in headers:
            self.send_header(name, value)
        if status != 204:
            self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def handle_request(self):
        store = self.server
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        url = urlsplit(self.path)
        key = unquote(url.path).lstrip("/").partition("/")[2]
        condition = CONDITIONAL if self.headers.get("If-Match") else ""
        fault = store.take_fault(self.command, key + condition)
        if fault in (DROP, LOST, LATE, OTHER_WRITER):
            if fault != DROP:
                assert self.command == "PUT"
                with store.lock:
                    if fault == LATE:
                        store.held.append((key, body, self.headers))
                    else:
                        store.put(key, body, self.headers)
                        if fault == OTHER_WRITER:
                            assert key == "CURRENT" and store.objects[key] == body
                            generation, _ = body.split(b"\n")
                            store.objects[key] = (
                                generation + b"\n" + str(uuid.uuid4()).encode()
                            )
            self.close_connection = True
            return
        if fault:
            self.answer(fault)
            return
        with store.lock:
            objects = store.objects
            found = objects.get(key)
            if store.page_requests is not None and re.search(PAGE, key):
                store.page_requests.append(
                    (self.command, key, self.headers.get("If-Match"))
                )
            if self.command == "PUT":
                if store.put(key, body, self.headers):
                    self.answer(200, headers=[("ETag", etag(body))])
                else:
                    self.answer(412)
            elif self.command == "DELETE":
                objects.pop(key, None)
                self.answer(204)
            elif key:
                if found is None:
                    self.answer(404)
                else:
                    self.answer(200, found, [("ETag", etag(found))])
            else:
                self.answer(200, listing(objects, parse_qs(url.query)))

    do_GET = do_PUT = do_DELETE = handle_request


def etag(body):
    return f'"{hashlib.md5(body).hexdigest()}"'


def listing(objects, query):
    prefix = query.get("prefix", [""])[0]
    after = query.get("continuation-token", [""])[0]
    limit = int(query.get("max-keys", ["1000"])[0])
    keys = sorted(k for k in objects if k.startswith(prefix) and k > after)
    page = keys[:limit]
    more = len(keys) > limit
    token = f"<NextContinuationToken>{page[-1]}</NextContinuationToken>" if more else ""
    return (
        '<?xml version="1.0" encoding="UTF-8"?><ListBucketResult>'
        f"<EncodingType>url</EncodingType><KeyCount>{len(page)}</KeyCount>"
        f"<IsTruncated>{'true' if more else 'false'}</IsTruncated>"
        + token
        + "".join(f"<Contents><Key>{quote(k)}</Key></Contents>" for k in page)
        + "</ListBucketResult>"
    ).encode()


class Store(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self):
        super().__init__(("127.0.0.1", 0), Handler)
        self.lock = threading.Lock()
        self.objects = {}
        self.page_requests = None
        self.faults = []
        self.failed = []
        self.held = []
        self.conditions = True
        threading.Thread(target=self.serve_forever, daemon=True).start()

    def handle_error(self, request, client_address):
        # The server under test closes connections when it stops.
        if not isinstance(sys.exc_info()[1], ConnectionError):
            super().handle_error(request, client_address)

    def put(self, key, body, headers):
        """Store the object unless a condition fails. Needs the lock."""
        found = self.objects.get(key)
        match = headers.get("If-Match")
        if headers.get("If-None-Match") and found is not None:
            return False
        if self.conditions and match and (found is None or match != etag(found)):
            return False
        self.objects[key] = body
        return True

    def release_late(self):
        """Apply the held requests. Return each key and if it was stored."""
        with self.lock:
            held, self.held = self.held, []
            return [(request[0], self.put(*request)) for request in held]

    def fail(self, method, pattern, *faults):
        """Fail the next len(faults) requests whose key matches pattern."""
        with self.lock:
            self.faults = [method, pattern, list(faults)]
            self.failed = []

    def take_fault(self, method, key):
        with self.lock:
            if not self.faults or not self.faults[2]:
                return None
            if method != self.faults[0] or not re.search(self.faults[1], key):
                return None
            self.failed.append(key)
            return self.faults[2].pop(0)

    def pending(self):
        with self.lock:
            return len(self.faults[2])


def write_until(client, written, done, first):
    """Write until done() holds. Return the first error, if any."""
    deadline = time.monotonic() + 60
    index = first
    while not done():
        assert time.monotonic() < deadline, "the expected event did not happen"
        try:
            # This writes a metadata page.
            client.call("FUNCTION", "LOAD", "REPLACE", LIBRARY.format(index))
        except H.Failure as failure:
            return str(failure)
        for _ in range(256):
            key, value = f"k{index % 4096}", f"{index}:".ljust(4096, "x")
            try:
                assert client.call("SET", key, value) == "OK"
            except H.Failure as failure:
                return str(failure)
            written[key] = value
            index += 1
    return None


def check(binary, store, directory, name, faults, error=None):
    arguments = [
        "--object-store=s3",
        f"--object-endpoint=http://127.0.0.1:{store.server_port}",
        "--object-region=us-east-1",
        f"--object-container={name}",
    ]
    store.objects.clear()
    store.faults = []
    written = {}
    first = 0
    with process(binary, directory / name, "first", extra=arguments) as (
        client,
        _,
        log,
    ):
        for method, pattern, *kinds in faults:
            store.fail(method, pattern, *kinds)
            if error is None:
                reply = write_until(client, written, lambda: not store.pending(), first)
                assert reply is None, (name, method, pattern, reply)
                first += 10_000
                continue
            reply = write_until(client, written, lambda: False, first)
            assert len(store.failed) == len(kinds), store.failed
            assert error in log.read_text(), log.read_text()[-4000:]
            print(f"{name}: writer stopped with {reply!r}")
            return log.read_text()
        # The data still reaches the archive and the local disk.
        text = log.read_text()
        assert "trying again" in text and "failed attempts" in text, text[-4000:]
        # Each request is repeated and named on its own.
        for method, *_ in faults:
            assert f"object storage: {method} " in text, (method, text[-4000:])
    with process(binary, directory / name, "second", extra=arguments) as (
        client,
        _,
        _,
    ):
        for key, value in written.items():
            assert client.call("GET", key) == value, key
    print(f"{name}: kept {len(written)} keys")


def cached_pages(binary, store, directory):
    """Each device owner reuses the ETag of the exact A/B slot it updates."""
    second = directory / "second.data"
    with second.open("wb") as file:
        os.posix_fallocate(file.fileno(), 0, 256 * 1024 * 1024)
    arguments = [
        "--data-file",
        str(second),
        "--object-store=s3",
        f"--object-endpoint=http://127.0.0.1:{store.server_port}",
        "--object-region=us-east-1",
        "--object-container=cached",
    ]
    store.objects.clear()
    store.faults = []
    with process(binary, directory / "cached", "first", extra=arguments) as (
        client,
        _,
        _,
    ):

        def update_slots(first):
            for version, command in enumerate(("FLUSHDB", "FLUSHALL"), first):
                assert client.call(command) == "OK"
                client.call("FUNCTION", "LOAD", "REPLACE", LIBRARY.format(version))

        # Warm both slots of the first epoch page and the system root on both
        # devices. The next pass must need neither a GET nor a stale-ETag retry.
        update_slots(0)
        with store.lock:
            before = {
                k: etag(v) for k, v in store.objects.items() if re.search(PAGE, k)
            }
            store.page_requests = []
        update_slots(2)
        with store.lock:
            requests, store.page_requests = store.page_requests, None
        assert len(requests) == 8, requests
        assert len({key for _, key, _ in requests}) == 8, requests
        for method, key, match in requests:
            assert method == "PUT" and match == before[key], (method, key, match)


def late_pages(binary, store, directory):
    """A page PUT that arrives late must not undo a later version."""
    arguments = [
        "--object-store=s3",
        f"--object-endpoint=http://127.0.0.1:{store.server_port}",
        "--object-region=us-east-1",
        "--object-container=late",
    ]
    store.objects.clear()
    store.faults = []

    with process(binary, directory / "late", "first", extra=arguments) as (
        client,
        _,
        log,
    ):
        assert "cannot use If-Match" not in log.read_text()
        for index, faults in enumerate(([LATE], [LOST], [LATE, LATE, 503], [DROP])):
            store.fail("PUT", PAGE, *faults)
            # Each load writes the other one of the two copies of a page.
            for version in range(4):
                library = LIBRARY.format(index * 4 + version)
                client.call("FUNCTION", "LOAD", "REPLACE", library)
            assert not store.pending() and len(store.failed) == len(faults)
            late = store.release_late()
            assert len(late) == faults.count(LATE), late
            assert not any(stored for _, stored in late), late
        client.call("SET", "key", "value")
    with process(binary, directory / "late", "second", extra=arguments) as (
        client,
        _,
        _,
    ):
        assert client.call("GET", "key") == "value"
        assert client.call("FCALL", "f", 0) == 15, "not the last library"
    print("late: no page went back to an earlier version")


def interrupted_check(binary, store, directory):
    """A start that fails at the check for If-Match can be repeated safely."""
    arguments = [
        "--object-store=s3",
        f"--object-endpoint=http://127.0.0.1:{store.server_port}",
        "--object-region=us-east-1",
        "--object-container=check",
    ]
    store.objects.clear()
    store.conditions = False
    for fault in (429, LATE):
        store.fail("PUT", CONDITIONAL, fault)
        started = False
        try:
            with process(binary, directory / "check", "refused", extra=arguments):
                started = True
        except AssertionError as error:
            # The server exits before it is ready. It must not hang instead.
            assert "readiness deadline" not in str(error), "the start hangs"
        assert not started and not store.pending(), store.failed
        # --load-rdb-replace works only as long as this key does not exist.
        assert "CURRENT" not in store.objects
    for reject_probe in (False, True):
        store.conditions = reject_probe
        if reject_probe:
            store.fail("PUT", "^probe/", 403)
        try:
            with process(binary, directory / "check", "refused", extra=arguments):
                raise RuntimeError("started without reliable conditional PUT")
        except AssertionError as failure:
            assert "readiness deadline" not in str(failure)
        assert "CURRENT" not in store.objects
    [(key, _)] = store.release_late()
    assert key.startswith("probe/")
    with process(binary, directory / "check", "verified", extra=arguments) as (
        client,
        _,
        _,
    ):
        assert client.call("SET", "key", "value") == "OK"
    print("check: no publication until conditional writes work")


def incarnation_recovery(binary, store, directory):
    """A lost last PUT, a delayed old PUT and a one-use checkpoint."""
    from server_probe import server, command, wait_for, current_generation

    root = directory / "epochs"
    root.mkdir()
    args = [
        "--object-store=s3",
        f"--object-endpoint=http://127.0.0.1:{store.server_port}",
        "--object-region=us-east-1",
        "--object-container=epochs",
        "--shutdown-checkpoint=yes",
    ]
    disk = root / "source"
    with disk.open("wb") as f:
        f.truncate(256 << 20)
    store.objects.clear()
    store.faults = []

    def keys():
        with store.lock:
            return {k for k in store.objects if re.search(FRAGMENT, k)}

    with server(binary, args, [disk], os.environ, root, crash=True) as c:
        assert command(c, "SET", "{a}foo", "initial") == b"OK"
        wait_for(lambda: bool(keys()), "first flush did not arrive")
        initial = keys()
        assert command(c, "SET", "{a}foo", "repaired") == b"OK"
        wait_for(lambda: bool(keys() - initial), "second flush did not arrive")
    missing = next(k for k in keys() - initial if b"repaired" in store.objects[k])
    fragment = store.objects.pop(missing)
    prefix = missing.rsplit("/", 4)[0] + "/"
    watermark = prefix + "meta/0/epoch-watermark"
    high = struct.unpack_from("<Q", store.objects[watermark], 40)[0]
    assert high == 1 << 18
    assert not any("/wal/" in k for k in store.objects)
    store.objects[prefix + "invalid-canary"] = b""
    store.fail("PUT", "/epoch-watermark", LATE)
    with server(binary, args, [disk], os.environ, root) as c:
        assert store.objects[missing] == fragment
        assert command(c, "GET", "{a}foo") == b"repaired"
        assert command(c, "SET", "{a}bar", "after restart") == b"OK"
    assert not store.pending()
    assert store.release_late() == [(watermark, False)]
    assert struct.unpack_from("<Q", store.objects[watermark], 40)[0] > high
    del store.objects[prefix + "invalid-canary"]
    new = next(k for k in keys() if b"after restart" in store.objects[k])
    assert int(new.split("/")[-2]) > high
    with server(binary, args, [disk], os.environ, root) as c:
        assert command(c, "GET", "{a}bar") == b"after restart"
    assert "loaded shutdown checkpoint" in (root / "server.log").read_text()
    # Create an extent, retire it and replay an old upload after GC.
    with server(binary, args, [disk], os.environ, root) as c:
        before = keys()
        assert command(c, "HSET", "blob", "field", b"retired!" * (1200 << 10)) == b"1"
        old = next(k for k in keys() - before if b"retired!" * 8 in store.objects[k])
        stale = store.objects[old]
        store.fail("PUT", TOMB, LATE)
        assert command(c, "HSET", "blob", "field", "live") == b"0"
        wait_for(lambda: old not in keys(), "retirement did not complete", timeout=30)
    assert not store.pending()
    assert all(not ok for _, ok in store.release_late())
    slot, epoch = map(int, old.split("/")[-3:-1])
    tomb = prefix + f"meta/0/tomb/{slot // 507}"
    assert (
        struct.unpack_from("<Q", store.objects[tomb], 40 + (slot % 507) * 8)[0] >= epoch
    )
    # Crash after the local scan bit clears and before the tombstone PUT.
    # This exercises replay from the old header even with no live BlockState.
    with server(binary, args, [disk], os.environ, root, crash=True) as c:
        before = keys()
        assert (
            command(c, "HSET", "pending", "field", b"pending!" * (1200 << 10)) == b"1"
        )
        pending = next(
            k for k in keys() - before if b"pending!" * 8 in store.objects[k]
        )
        store.fail("PUT", TOMB, *([503] * 20))
        failures = len(store.failed)
        assert command(c, "HSET", "pending", "field", "updated") == b"0"
        wait_for(lambda: len(store.failed) > failures, "no retirement PUT")
    store.faults = []
    slot, epoch = map(int, pending.split("/")[-3:-1])

    def retired():
        return (
            struct.unpack_from("<Q", store.objects[tomb], 40 + (slot % 507) * 8)[0]
            >= epoch
        )

    assert not retired()
    with server(binary, args, [disk], os.environ, root) as c:
        assert retired()
        assert command(c, "HGET", "pending", "field") == b"updated"
    store.objects[old] = stale
    target = root / "target"
    with target.open("wb") as f:
        f.truncate(256 << 20)

    def restore():
        return subprocess.run(
            [
                binary,
                *args,
                "--object-restore-local",
                "--threads=2",
                f"--data-file={target}",
                "--logtostderr",
            ],
            capture_output=True,
            timeout=60,
        )

    saved = store.objects.pop(tomb)
    assert restore().returncode != 0
    store.objects[tomb] = saved
    result = restore()
    assert result.returncode == 0, result.stderr[-2000:]
    with server(binary, args, [target], os.environ, root) as c:
        assert command(c, "HGET", "blob", "field") == b"live"
        assert command(c, "HGET", "pending", "field") == b"updated"
        assert command(c, "GET", "{a}foo") == b"repaired"
        published = f"blocks/{current_generation(store.objects['CURRENT'])}/"
        assert published != prefix and store.objects[old] == stale
        restored = [store.objects[k] for k in keys() if k.startswith(published)]
        assert restored and not any(b"retired!" * 8 in body for body in restored)
    print(
        "epochs: tail repaired, checkpoint loaded, stale fragment excluded from restore"
    )


def interrupted_first_header(binary, store, directory, retired):
    """A dirty slot can have a torn first header before its first PUT."""
    from native_ack_e2e import crc32c
    from server_probe import command, dirty_slots, server, wait_for

    root = directory / ("retired" if retired else "empty")
    root.mkdir()
    disk = root / "source"
    with disk.open("wb") as f:
        f.truncate(256 << 20)
    args = [
        "--object-store=s3",
        f"--object-endpoint=http://127.0.0.1:{store.server_port}",
        "--object-region=us-east-1",
        "--object-container=headers",
    ]
    store.objects.clear()
    store.faults = []

    def start(**options):
        return server(binary, args, [disk], os.environ, root, **options)

    with start() as c:
        assert command(c, "SET", "stable", "preserved") == b"OK"
    with start(crash=True) as c:
        before = set(store.objects)
        assert command(c, "SET", "new", "first-flush") == b"OK"
        wait_for(
            lambda: any(re.search(FRAGMENT, k) for k in set(store.objects) - before),
            "first fragment was not published",
        )
    key = next(
        k for k in set(store.objects) - before if b"first-flush" in store.objects[k]
    )
    prefix, device, slot, epoch, offset = key.rsplit("/", 4)
    slot = int(slot)
    assert offset == "8192" and slot in dirty_slots(disk)
    base = slot * (8 << 20)
    with disk.open("r+b") as f:
        f.seek(base)
        assert f.read(8192) == store.objects[key][:4096] + bytes(4096)
        # Keep only the beginning of A. Neither the checksum nor the
        # allocation epoch can be trusted after this interruption.
        f.seek(base + 8)
        f.write(bytes(4096 - 8))

    def refused(message):
        (root / "server.log").unlink()
        try:
            with start():
                raise RuntimeError("started with an unresolved damaged header")
        except AssertionError as error:
            assert message in str(error), error
        assert slot in dirty_slots(disk)

    if retired:
        # Reproduce a delayed upload of a retired allocation in this slot.
        tomb = f"{prefix}/meta/{device}/tomb/{slot // 507}"
        page = bytearray(store.objects[tomb])
        struct.pack_into("<Q", page, 40 + (slot % 507) * 8, int(epoch))
        struct.pack_into("<I", page, 32, 0)
        struct.pack_into("<I", page, 32, crc32c(page))
        store.objects[tomb] = bytes(page)
        store.fail("GET", TOMB, 403)
        refused("HTTP 403")
        assert store.failed == [tomb]
        # A live epoch must still prevent reuse alongside the stale one.
        live = f"{prefix}/{device}/{slot}/{int(epoch) + 1}/{offset}"
        store.objects[live] = store.objects[key]
        refused("no usable header for archive synchronization")
        del store.objects[live]
    else:
        refused("no usable header for archive synchronization")
        del store.objects[key]
        with disk.open("r+b") as f:
            f.seek(base + 4096)
            f.write(b"x")
        refused("no usable header for archive synchronization")
        with disk.open("r+b") as f:
            f.seek(base + 4096)
            f.write(b"\0")
        store.fail("GET", LISTING, 403)
        refused("HTTP 403")
        assert store.failed == [""]

    # A generation-wide scan would encounter this unrelated invalid key.
    store.objects[prefix + "/invalid-canary"] = b""
    with start() as c:
        assert command(c, "GET", "stable") == b"preserved"
        assert command(c, "GET", "new") is None
        assert slot not in dirty_slots(disk)
        assert (key in store.objects) == retired
    print(f"torn first header: recovered with {root.name} slot")


def late_current(binary, store, directory):
    """A timed-out publication must lose to restart or candidate cleanup."""
    from server_probe import server, command, drain, current_generation, free_ports

    root = directory / "current"
    root.mkdir()
    disk = root / "source"
    with disk.open("wb") as f:
        f.truncate(256 << 20)
    args = [
        "--object-store=s3",
        f"--object-endpoint=http://127.0.0.1:{store.server_port}",
        "--object-region=us-east-1",
        "--object-container=current",
    ]
    store.objects.clear()
    # Losing the reply to either form of publication must still bind the
    # exact generation on disk. A second baseline would change its UUID.
    store.fail("PUT", "^CURRENT$", LOST)
    with server(binary, args, [disk], os.environ, root) as c:
        assert command(c, "SET", "original", "before") == b"OK"
    assert store.failed == ["CURRENT"]
    first = current_generation(store.objects["CURRENT"])
    with server(binary, args, [disk], os.environ, root):
        assert current_generation(store.objects["CURRENT"]) == first
    with server(binary, [], [disk], os.environ, root) as c:
        assert command(c, "SET", "detached", "local") == b"OK"
    store.fail("PUT", "^CURRENT if-match$", LOST)
    with server(binary, args, [disk], os.environ, root) as c:
        assert command(c, "GET", "detached") == b"local"
    assert store.failed == ["CURRENT if-match"]
    replacement = current_generation(store.objects["CURRENT"])
    assert replacement != first
    with server(binary, args, [disk], os.environ, root):
        assert current_generation(store.objects["CURRENT"]) == replacement

    def run(path, *options):
        return subprocess.run(
            [
                binary,
                *args,
                "--threads=2",
                "--logtostderr",
                f"--data-file={path}",
                *options,
            ],
            cwd=root,
            capture_output=True,
            timeout=60,
        )

    def convert(*options):
        return run(disk, "--object-restore-and-publish", *options)

    # The client exits after readback sees the old CURRENT. If the switch
    # later succeeds, restart must recognize its generation without a new
    # upload. If it is still pending, the fresh baseline must fence it out.
    for arrives in (True, False):
        with server(binary, [], [disk], os.environ, root) as c:
            assert command(c, "SET", "unpublished", str(arrives)) == b"OK"
        before = store.objects["CURRENT"]
        store.fail("PUT", "^CURRENT if-match$", LATE)
        port, metrics = free_ports()
        failed = run(
            disk, "--no-pin-workers", f"--port={port}", f"--metrics-port={metrics}"
        )
        assert failed.returncode != 0 and len(store.held) == 1
        assert store.objects["CURRENT"] == before
        candidate = current_generation(store.held[0][1])
        assert candidate != current_generation(before)
        if arrives:
            assert store.release_late() == [("CURRENT", True)]
        with server(binary, args, [disk], os.environ, root) as c:
            assert command(c, "GET", "unpublished") == str(arrives).encode()
            selected = current_generation(store.objects["CURRENT"])
            assert selected != current_generation(before)
            assert (selected == candidate) == arrives
            if not arrives:
                assert store.release_late() == [("CURRENT", False)]

    original = store.objects["CURRENT"]
    generation = current_generation(original)
    # Conversion onto separate disks leaves the source bound to CURRENT.
    # Restart and cleanup must each fence delayed switches in this case too.
    other = root / "other"
    with other.open("wb") as f:
        f.truncate(256 << 20)

    def hold_publication():
        before = store.objects["CURRENT"]
        store.fail("PUT", "^CURRENT if-match$", LATE)
        failed = run(other, "--object-restore-and-publish")
        assert failed.returncode != 0 and len(store.held) == 1
        assert store.objects["CURRENT"] == before
        assert current_generation(store.held[0][1]) != generation

    hold_publication()
    with server(binary, args, [disk], os.environ, root, crash=True) as c:
        assert command(c, "SET", "new", "durable-after-restart") == b"OK"
        drain(c)
        assert store.release_late() == [("CURRENT", False)]
        refreshed = store.objects["CURRENT"]
        assert refreshed != original and current_generation(refreshed) == generation
        assert command(c, "SET", "later", "after-delayed-switch") == b"OK"
        drain(c)
    # Without a fresh ETag, cleanup could delete the very generation that
    # a delayed PUT will subsequently make current.
    hold_publication()
    candidate = current_generation(store.held[0][1])
    registration = "generation/" + candidate
    assert registration in store.objects
    snapshot = store.objects.copy()
    store.fail("PUT", "^CURRENT if-match$", 412)
    assert convert().returncode != 0 and not store.pending()
    assert store.objects == snapshot
    cleanup = convert()
    assert cleanup.returncode == 0, cleanup.stderr[-2000:]
    assert registration not in store.objects
    assert store.release_late() == [("CURRENT", False)]
    assert current_generation(store.objects["CURRENT"]) == generation

    # A failed refresh must stop startup. Even if that request arrives
    # later, the next successful start must have superseded its ETag.
    store.fail("PUT", "^CURRENT if-match$", LATE)
    port, metrics = free_ports()
    failed = run(
        disk, "--no-pin-workers", f"--port={port}", f"--metrics-port={metrics}"
    )
    assert failed.returncode != 0 and not store.pending(), failed.stderr[-2000:]
    with server(binary, args, [disk], os.environ, root) as c:
        assert store.release_late() == [("CURRENT", False)]
        assert command(c, "GET", "new") == b"durable-after-restart"
        assert command(c, "GET", "later") == b"after-delayed-switch"
    # Read the selected generation on a different disk, with no local repair.
    target = root / "target"
    with target.open("wb") as f:
        f.truncate(256 << 20)
    before = store.objects["CURRENT"]
    restored = run(target, "--object-restore-local")
    assert restored.returncode == 0, restored.stderr[-2000:]
    assert store.objects["CURRENT"] == before
    with server(binary, [], [target], os.environ, root) as c:
        assert command(c, "GET", "new") == b"durable-after-restart"
        assert command(c, "GET", "later") == b"after-delayed-switch"
    # The same generation with a different writer cannot confirm our switch.
    store.fail("PUT", "^CURRENT if-match$", OTHER_WRITER)
    assert convert("--object-device-weights=0=2").returncode != 0
    assert (
        not store.pending()
        and current_generation(store.objects["CURRENT"]) != generation
    )
    assert f"generation/{generation}" in store.objects
    print("CURRENT: late publication rejected after restart and cleanup")


def bitmap_bootstrap(binary, store, directory):
    """Every first dirty update has a durable, checksummed predecessor."""
    from native_ack_e2e import crc32c
    from server_probe import command, server

    root = directory / "bitmap"
    root.mkdir()
    disk = root / "source"
    with disk.open("wb") as f:
        f.truncate(256 << 20)
    args = [
        "--object-store=s3",
        f"--object-endpoint=http://127.0.0.1:{store.server_port}",
        "--object-region=us-east-1",
        "--object-container=bitmap",
    ]
    store.objects.clear()
    store.faults = []
    # This device has one scan bitmap pair followed by one shared pair.
    base = 71 * 4096
    with server(binary, args, [disk], os.environ, root, crash=True):
        with disk.open("rb") as f:
            f.seek(base)
            seed = bytearray(f.read(4096))
            assert f.read(4096) == bytes(4096)
        assert struct.unpack_from("<H", seed, 12)[0] == 6
        assert struct.unpack_from("<IQ", seed, 20) == (4, 1)
        assert not any(seed[40:])
        checksum = struct.unpack_from("<I", seed, 32)[0]
        struct.pack_into("<I", seed, 32, 0)
        assert crc32c(seed) == checksum

    # Simulate an incomplete first dirty write in B. A must remain usable.
    with disk.open("r+b") as f:
        f.seek(base + 4096)
        f.write(seed[:16])
    with server(binary, args, [disk], os.environ, root) as c:
        assert command(c, "SET", "after-torn-write", "saved") == b"OK"
    with server(binary, args, [disk], os.environ, root) as c:
        assert command(c, "GET", "after-torn-write") == b"saved"

    # Once the archive label is durable, neither copy can be discarded
    # if both are corrupt. Even CURRENT must remain untouched.
    previous = store.objects.copy()
    with disk.open("r+b") as f:
        f.seek(base)
        f.write(b"x" * 8192)
    try:
        with server(binary, args, [disk], os.environ, root):
            raise RuntimeError("discarded a damaged archive bitmap")
    except AssertionError as error:
        assert "both fixed-metadata page slots are corrupt" in str(error), error
    assert previous == store.objects

    # Retry an interrupted seed before the label upgrade. An otherwise
    # usable checkpoint root must not prevent recovery from the record scan.
    store.objects.clear()
    legacy = root / "checkpoint"
    with legacy.open("wb") as f:
        f.truncate(256 << 20)
    checkpoint = ["--shutdown-checkpoint=yes"]
    with server(binary, checkpoint, [legacy], os.environ, root) as c:
        assert command(c, "SET", "before-upgrade", "saved") == b"OK"
    with legacy.open("r+b") as f:
        f.seek(base)
        pages = [f.read(4096), f.read(4096)]
        assert any(
            struct.unpack_from("<H", p, 12)[0] == 3 and any(p[40:]) for p in pages
        )
        f.seek(base)
        f.write(seed[:16] + bytes(8192 - 16))
    log = root / "server.log"
    offset = log.stat().st_size
    with server(binary, args + checkpoint, [legacy], os.environ, root) as c:
        assert command(c, "GET", "before-upgrade") == b"saved"
    startup = log.read_bytes()[offset:]
    assert b"ignoring corrupt legacy checkpoint bitmap" in startup
    assert b"loaded shutdown checkpoint" not in startup
    print("bitmap: first dirty write recovered, damaged archive pair rejected")


def upgrade_legacy(binary, store, directory):
    """Read v1 fragments on replacement disks and upgrade on the original set."""
    from server_probe import server, command, current_generation

    root = directory / "legacy"
    root.mkdir()
    args = [
        "--object-store=s3",
        f"--object-endpoint=http://127.0.0.1:{store.server_port}",
        "--object-region=us-east-1",
        "--object-container=legacy",
    ]
    disk = root / "source"
    target = root / "target"
    for path in (disk, target):
        with path.open("wb") as f:
            f.truncate(128 << 20)
    store.objects.clear()
    with server(binary, [], [disk], os.environ, root) as c:
        assert command(c, "SET", "legacy", "original") == b"OK"
    with disk.open("rb") as f:
        label = f.read(4096)
        assert struct.unpack_from("<I", label, 8)[0] == 2
    with server(binary, args, [disk], os.environ, root) as c:
        assert command(c, "GET", "legacy") == b"original"
    objects = store.objects
    original = current_generation(objects["CURRENT"])
    objects["CURRENT"] = original.encode()  # Legacy CURRENT is a bare UUID.
    layout = "generation/" + original
    # v1 has the same checksummed rows, no epoch pages or epoch key segment.
    objects[layout] = objects[layout].replace(b"lavik-layout-v2", b"lavik-layout-v1")
    for key in list(objects):
        if re.search(FRAGMENT, key):
            block, _, offset = key.rsplit("/", 2)
            objects[f"{block}/{offset}"] = objects.pop(key)
        elif "/tomb/" in key or key.endswith("/epoch-watermark"):
            del objects[key]

    def offline(mode, path, *, check=True):
        return subprocess.run(
            [binary, *args, mode, "--threads=2", f"--data-file={path}"],
            check=check,
            timeout=60,
            cwd=root,
        )

    offline("--object-restore-local", target)
    with server(binary, [], [target], os.environ, root) as c:
        assert command(c, "GET", "legacy") == b"original"
    assert objects["CURRENT"] == original.encode()
    # Reproduce a torn v2 -> v3 label upgrade. Archive preflight and native
    # startup must both use the shadow in the last page of the metadata area.
    shadow = bytes(byte ^ 255 for byte in label[:8]) + label[8:]
    with disk.open("r+b", buffering=0) as f:
        f.seek((8 << 20) - 4096)
        f.write(shadow)
        f.seek(0)
        f.write(bytes(4096))
        # The v2 label proves this unreadable pair held only optional
        # checkpoint metadata. A torn attempt to seed the pair can retry.
        f.seek(71 * 4096)
        f.write(b"x" * 8192)
        os.fsync(f.fileno())
    # Publishing and binding the upgrade must not depend on listing the
    # generation catalog. Leave the old objects for offline collection.
    old_prefix = f"blocks/{original}/"
    old = {k: v for k, v in objects.items() if k.startswith(old_prefix)}
    store.fail("GET", LISTING, 403)
    with server(binary, args, [disk], os.environ, root) as c:
        assert command(c, "GET", "legacy") == b"original"
        with disk.open("rb", buffering=0) as f:
            assert struct.unpack_from("<I", f.read(4096), 8)[0] == 3
            f.seek((8 << 20) - 4096)
            assert f.read(4096) == bytes(4096)
        current = current_generation(objects["CURRENT"])
        assert current != original
        assert objects["generation/" + current].startswith(b"lavik-layout-v2")
        assert any(
            re.search(FRAGMENT, k) and b"original" in v for k, v in objects.items()
        )
    assert store.pending() == 1 and layout in objects
    assert (
        "ignoring corrupt legacy checkpoint bitmap" in (root / "server.log").read_text()
    )
    assert old and all(objects[k] == v for k, v in old.items())
    # A failed offline deletion must not cause the next server to upload
    # another baseline. Retrying on the published disks only runs GC.
    store.fail("DELETE", "^" + old_prefix, 403)
    failed = offline("--object-restore-and-publish", disk, check=False)
    assert failed.returncode != 0 and not store.pending() and layout in objects
    with server(binary, args, [disk], os.environ, root) as c:
        assert current_generation(objects["CURRENT"]) == current
        assert command(c, "GET", "legacy") == b"original"
        assert command(c, "SET", "after-upgrade", "preserved") == b"OK"
    assert layout in objects
    offline("--object-restore-and-publish", disk)
    assert layout not in objects and not any(k.startswith(old_prefix) for k in objects)
    assert current_generation(objects["CURRENT"]) == current
    offline("--object-restore-local", target)
    with server(binary, [], [target], os.environ, root) as c:
        assert command(c, "MGET", "legacy", "after-upgrade") == [
            b"original",
            b"preserved",
        ]
    print("legacy: v1 restore, v2 publication and offline generation cleanup passed")


def main():
    binary = os.path.abspath(sys.argv[1])
    os.environ["AWS_ACCESS_KEY_ID"] = "test"
    os.environ["AWS_SECRET_ACCESS_KEY"] = "test"
    store = Store()
    with tempfile.TemporaryDirectory(prefix="lavik-archive-retry-") as root:
        directory = Path(root)
        check(
            binary,
            store,
            directory,
            "transient",
            [
                ("PUT", FRAGMENT, 503, 429, 500, DROP),
                ("PUT", TOMB, 503, DROP),
                ("PUT", PAGE, 503),
                ("DELETE", FRAGMENT, 503, DROP, 429),
                # The removal of a retired block lists its fragments.
                ("GET", LISTING, 500, DROP),
            ],
        )
        check(
            binary, store, directory, "forbidden", [("PUT", FRAGMENT, 403)], "HTTP 403"
        )
        cached_pages(binary, store, directory)
        late_pages(binary, store, directory)
        interrupted_check(binary, store, directory)
        incarnation_recovery(binary, store, directory)
        interrupted_first_header(binary, store, directory, retired=False)
        interrupted_first_header(binary, store, directory, retired=True)
        late_current(binary, store, directory)
        bitmap_bootstrap(binary, store, directory)
        upgrade_legacy(binary, store, directory)
    store.shutdown()


if __name__ == "__main__":
    main()
