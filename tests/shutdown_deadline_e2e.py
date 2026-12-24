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
from tx_commit_retry_e2e import command, server, wait_for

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
# The server logs this when requests are still running at the deadline.
DEADLINE_PASSED = f"commands are still running {DRAIN_LIMIT} seconds after"
ENDLESS = "while true do end"
LOOPS = "loops"  # replaced by a count that takes longer than the deadline
# Each runs in one EXEC, which goes on after a failed command.
TRANSACTIONS = {
    # The first script writes only after the deadline, and the second one starts
    # after it, when the connection is closed already. That must not fail its
    # WAIT, which cannot block here. All four writes must be saved together.
    "exec-write": [
        ["SET", "{x}first", "v"],
        [
            "EVAL",
            "for i = 1, tonumber(ARGV[1]) do end redis.call('SET', KEYS[1], 'v')",
            "1",
            "{x}second",
            LOOPS,
        ],
        [
            "EVAL",
            "redis.call('WAIT', 1, 0) redis.call('SET', KEYS[1], 'v')",
            "1",
            "{x}third",
        ],
        ["SET", "{x}last", "v"],
    ],
    # A script without keys cannot write, so it must not delay the shutdown.
    "exec-keyless": [["SET", "{x}first", "v"], ["EVAL", ENDLESS, "0"]],
    # Nothing else in these writes, so the script must not delay the shutdown.
    "exec-read": [["GET", "{x}first"], ["EVAL", ENDLESS, "1", "{x}second"]],
    "exec-script": [["EVAL", ENDLESS, "1", "{x}first"]],
}
# Every other key of a transaction must be absent after the restart.
SAVED = {
    "exec-write": ("{x}first", "{x}second", "{x}third", "{x}last"),
    "exec-keyless": ("{x}first",),
}


def loops_for(client, seconds):
    """Scripts have no clock, so measure how far one counts in a second.

    A busy machine can only make a sample too slow, which would make the script
    too short. The fastest of several samples counts.
    """
    count = 20_000_000
    fastest = float("inf")
    for _ in range(3):
        started = time.monotonic()
        command(client, "EVAL", "for i = 1, tonumber(ARGV[1]) do end", "0", str(count))
        fastest = min(fastest, time.monotonic() - started)
    return int(count * seconds / fastest)


def script_is_busy(client):
    client.socket.sendall(b"*1\r\n$6\r\nDBSIZE\r\n")
    return client.stream.readline().startswith(b"-BUSY")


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
            commands = [args]
            if case in TRANSACTIONS:
                loops = str(loops_for(client, 3 * DRAIN_LIMIT))
                queued = [
                    [loops if a == LOOPS else a for a in args]
                    for args in TRANSACTIONS[case]
                ]
                commands = [["MULTI"], *queued, ["EXEC"]]
                # Other clients see BUSY as soon as the script runs this long.
                command(client, "CONFIG", "SET", "lua-time-limit", "10")
            busy.socket.sendall(
                b"".join(
                    b"*%d\r\n" % len(args)
                    + b"".join(b"$%d\r\n%s\r\n" % (len(a), a.encode()) for a in args)
                    for args in commands
                )
            )
            if case in TRANSACTIONS:
                wait_for(lambda: script_is_busy(client), "the script did not start")
            else:
                time.sleep(1)
            started = time.monotonic()
            process.send_signal(signal.SIGTERM)
            assert process.wait(timeout=60) == 0
            elapsed = time.monotonic() - started
            print(f"{case}: stopped after {elapsed:.1f} s")
            # Without this the request ended by itself and the case shows nothing.
            log = (path / "server.log").read_text()
            assert DEADLINE_PASSED in log, "the request ended before the deadline"
        finally:
            busy.close()
    with server(binary, path, checkpoint=True, workers=2) as (client, _):
        assert command(client, "GET", "big") == BIG
        written = b"v" if case.endswith("write-script") else None
        for key in ("{w}first", "{w}last"):
            assert command(client, "GET", key) == written
        for key in ("{x}first", "{x}second", "{x}third", "{x}last"):
            written = b"v" if key in SAVED.get(case, ()) else None
            assert command(client, "GET", key) == written, key


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(
        prefix="lavik-shutdown-", dir=os.environ.get("LAVIK_TEST_DATA_DIR")
    ) as directory:
        for case in (*COMMANDS, *SCRIPTS, *TRANSACTIONS):
            check(str(Path(sys.argv[1]).resolve()), Path(directory) / case, case)
    print("PASS shutdown deadline")
