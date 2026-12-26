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
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, quote, unquote, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from redis_follower_smoke import H, process

DROP = "close without an answer"
LOST = "take effect, close without an answer"
LATE = "close without an answer, take effect when the test releases it"

# Keys of the archive, after "blocks/<generation>/".
FRAGMENT = r"^blocks/[^/]+/\d+/\d+/\d+$"
MARKER = "/wal/"
PAGE = "/meta/"
LISTING = "^$"
# Added to the key of a request with If-Match.
CONDITIONAL = " if-match"
LIBRARY = "#!lua name=lib\nredis.register_function('f', function() return {} end)"


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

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
        if fault in (DROP, LOST, LATE):
            if fault != DROP:
                assert self.command == "PUT"
                with store.lock:
                    if fault == LOST:
                        store.put(key, body, self.headers)
                    else:
                        store.held.append((key, body, self.headers))
            self.close_connection = True
            return
        if fault:
            self.answer(fault)
            return
        with store.lock:
            objects = store.objects
            found = objects.get(key)
            if store.page_requests is not None and PAGE in key:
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
            before = {k: etag(v) for k, v in store.objects.items() if PAGE in k}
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
    with process(binary, directory / "check", "started", extra=arguments) as (
        client,
        _,
        log,
    ):
        assert "cannot use If-Match" in log.read_text()
        assert client.call("SET", "key", "value") == "OK"
        # The service ignores the condition, so the request is stored now. It
        # must not belong to the archive.
        [(key, stored)] = store.release_late()
        assert stored and not key.startswith("blocks/"), key
    print("check: a failed start left nothing in the archive")


def refused_check(binary, store, directory):
    """Access rules for the keys of the archive alone do not stop the server."""
    arguments = [
        "--object-store=s3",
        f"--object-endpoint=http://127.0.0.1:{store.server_port}",
        "--object-region=us-east-1",
        "--object-container=rules",
    ]
    store.objects.clear()
    store.conditions = True
    store.fail("PUT", "^probe/", 403)
    with process(binary, directory / "rules", "first", extra=arguments) as (
        client,
        _,
        log,
    ):
        assert not store.pending()
        assert "cannot use If-Match" in log.read_text()
        assert client.call("SET", "key", "value") == "OK"
    assert "CURRENT" in store.objects
    with process(binary, directory / "rules", "second", extra=arguments) as (
        client,
        _,
        log,
    ):
        assert "cannot use If-Match" not in log.read_text()
        assert client.call("GET", "key") == "value"
    print("check: the server started without access to probe/")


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
                ("PUT", MARKER, 503, DROP),
                ("PUT", PAGE, 503),
                ("DELETE", MARKER, 503, 429),
                ("DELETE", FRAGMENT, 503, 429),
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
        refused_check(binary, store, directory)
        # These keys are used again. A second request is not safe while the
        # first one may still arrive. For a page this holds only if the service
        # ignores If-Match.
        for method, pattern in (("DELETE", MARKER), ("PUT", PAGE)):
            store.conditions = method == "DELETE"
            log = check(
                binary,
                store,
                directory,
                f"unanswered-{method.lower()}",
                [(method, pattern, DROP)],
                f"object storage: {method}",
            )
            assert ("cannot use If-Match" in log) != store.conditions, log
    store.shutdown()


if __name__ == "__main__":
    main()
