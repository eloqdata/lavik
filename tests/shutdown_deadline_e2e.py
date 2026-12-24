#!/usr/bin/env python3
# Copyright (C) 2026 EloqData Inc. SPDX-License-Identifier: Apache-2.0
"""A signal stops the server despite blocked clients, unread replies and scripts."""

import os
from pathlib import Path
import signal
import socket
import sys
import tempfile
import time

from defrag_payload_e2e import Client
from tx_commit_retry_e2e import command, server

BIG = b"x" * (32 << 20)
COMMANDS = {
    "unread-reply": ["GET", "big"],
    "blocked-pop": ["BLPOP", "{w}first", "0"],
}
SCRIPTS = {
    # The error raised by the instruction hook is caught over and over.
    "read-script": "while true do pcall(function() while true do end end) end",
    "command-script": "while true do pcall(redis.call, 'GET', KEYS[1]) end",
    # Runs past the deadline. Its writes must be saved together or not at all.
    "write-script": "redis.call('SET', KEYS[1], 'v') "
    "for i = 1, tonumber(ARGV[1]) do end redis.call('SET', KEYS[2], 'v')",
    "nested-write-script": "pcall(function() redis.call('SET', KEYS[1], 'v') "
    "coroutine.wrap(function() for i = 1, tonumber(ARGV[1]) do end "
    "redis.call('SET', KEYS[2], 'v') end)() end)",
}
DRAIN_LIMIT = 5


def loops_for(client, seconds):
    """Scripts have no clock, so measure how far one counts in a second."""
    started = time.monotonic()
    count = 20_000_000
    command(client, "EVAL", "for i = 1, tonumber(ARGV[1]) do end", "0", str(count))
    return int(count * seconds / (time.monotonic() - started))


def check(binary, path, case):
    path.mkdir()
    with (path / "data").open("wb") as disk:
        disk.truncate(256 * 1024 * 1024)
    with server(binary, path, checkpoint=True, workers=2) as (client, process):
        busy = Client(client.socket.getpeername()[1])
        try:
            assert command(client, "SET", "big", BIG) == b"OK"
            busy.socket.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
            args = COMMANDS.get(case)
            if case in SCRIPTS:
                args = ["EVAL", SCRIPTS[case], "2", "{w}first", "{w}last"]
                args.append(str(loops_for(client, 3 * DRAIN_LIMIT)))
            busy.socket.sendall(
                b"*%d\r\n" % len(args)
                + b"".join(b"$%d\r\n%s\r\n" % (len(a), a.encode()) for a in args)
            )
            time.sleep(1)
            started = time.monotonic()
            process.send_signal(signal.SIGTERM)
            assert process.wait(timeout=60) == 0
            elapsed = time.monotonic() - started
            print(f"{case}: stopped after {elapsed:.1f} s")
            assert elapsed > DRAIN_LIMIT - 1
        finally:
            busy.close()
    with server(binary, path, checkpoint=True, workers=2) as (client, _):
        assert command(client, "GET", "big") == BIG
        written = b"v" if case.endswith("write-script") else None
        for key in ("{w}first", "{w}last"):
            assert command(client, "GET", key) == written


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(
        prefix="lavik-shutdown-", dir=os.environ.get("LAVIK_TEST_DATA_DIR")
    ) as directory:
        for case in (*COMMANDS, *SCRIPTS):
            check(str(Path(sys.argv[1]).resolve()), Path(directory) / case, case)
    print("PASS shutdown deadline")
