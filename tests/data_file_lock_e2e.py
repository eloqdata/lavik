#!/usr/bin/env python3
# Copyright (C) 2026 EloqData Inc.
# SPDX-License-Identifier: Apache-2.0

"""A second server must not open a data file that another server still uses."""

import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time


def free_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


class Server:
    def __init__(self, binary, data, log):
        self.port = free_port()
        self.log = log
        with open(log, "wb") as output:
            self.process = subprocess.Popen(
                [binary, "--bind", "127.0.0.1", "--port", str(self.port)]
                + ["--data-file", str(data), "--threads", "1", "--logtostderr"],
                stdout=output,
                stderr=subprocess.STDOUT,
            )

    def command(self, *args):
        request = b"*%d\r\n" % len(args)
        request += b"".join(b"$%d\r\n%s\r\n" % (len(arg), arg) for arg in args)
        with socket.create_connection(("127.0.0.1", self.port), 5) as client:
            client.sendall(request)
            return client.recv(4096)

    def wait_ready(self):
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            assert self.process.poll() is None, self.log.read_text()
            try:
                if self.command(b"PING") == b"+PONG\r\n":
                    return
            except OSError:
                pass
            time.sleep(0.05)
        raise AssertionError("server did not become ready: " + self.log.read_text())


def main():
    root = os.environ.get("LAVIK_TEST_DATA_DIR") or None
    with tempfile.TemporaryDirectory(prefix="lavik-lock-", dir=root) as directory:
        directory = Path(directory)
        data = directory / "data"
        with open(data, "wb") as output:
            os.posix_fallocate(output.fileno(), 0, 256 << 20)
        servers = []
        try:
            first = Server(sys.argv[1], data, directory / "first.log")
            servers.append(first)
            first.wait_ready()
            assert first.command(b"SET", b"key", b"value") == b"+OK\r\n"

            second = Server(sys.argv[1], data, directory / "second.log")
            servers.append(second)
            try:
                code = second.process.wait(30)
            except subprocess.TimeoutExpired:
                raise AssertionError("two servers share one data file") from None
            assert code == 1, code
            log = second.log.read_text()
            assert f"data file is in use by another process or mount: {data}" in log

            # The refused server changed nothing. The kill needs no cleanup and
            # the successor starts while the first owner is still being reaped.
            assert first.command(b"GET", b"key") == b"$5\r\nvalue\r\n"
            time.sleep(1)
            first.process.kill()
            third = Server(sys.argv[1], data, directory / "third.log")
            servers.append(third)
            third.wait_ready()
            assert third.command(b"GET", b"key") == b"$5\r\nvalue\r\n"
        finally:
            for server in servers:
                server.process.kill()
                server.process.wait()


if __name__ == "__main__":
    main()
