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

"""A replica host that vanishes must not block writes for long.

The peer sockets drop everything that arrives, so the source gets neither an ACK
nor a reset, as after a power loss.
"""

import fcntl
import os
from pathlib import Path
import socket
import sys
import tempfile
import time

from native_ack_e2e import full_peer, online_peer
from redis_follower_smoke import Client, process, F
from replication_observability_e2e import wait

IP_MINTTL = 21
SIOCOUTQ = 0x5411
SILENCE_MS = 2000


def vanish(sock):
    # Unacknowledged data would be retransmitted, and a dead host sends nothing.
    deadline = time.monotonic() + 5
    while fcntl.ioctl(sock, SIOCOUTQ, bytes(4)) != bytes(4):
        assert time.monotonic() < deadline
        time.sleep(0.001)
    # The peer drops every packet that did not start with the maximal TTL.
    sock.setsockopt(socket.IPPROTO_IP, IP_MINTTL, 255)


def replicas(client):
    info = client.call("INFO", "replication")
    info = info.decode() if isinstance(info, bytes) else info
    return int(info.split("connected_slaves:")[1].split("\r\n")[0])


def overfill_backlog(client):
    """Writes several times the backlog. Returns how long the replies took."""
    started = time.monotonic()
    value = "x" * (1 << 20)
    for i in range(48):
        client.socket.sendall(F.encode_resp(["SET", f"k:{i}", value]))
        assert F.read_resp(client.reader) == "OK"
    return time.monotonic() - started


def main():
    os.environ["LAVIK_REPLICATION_PEER_SILENCE_MS"] = str(SILENCE_MS)
    with tempfile.TemporaryDirectory(
        prefix="lavik-peer-silence-", dir=os.environ.get("LAVIK_TEST_DATA_DIR")
    ) as directory:

        def source(case):
            return process(
                sys.argv[1],
                Path(directory) / case,
                case,
                workers=1,
                extra=("--repl-backlog-size", str(8 << 20)),
            )

        with source("online") as (client, port, _):
            client.socket.settimeout(30)
            with online_peer(port) as (flow, _):
                assert replicas(client) == 1
                vanish(flow)
                elapsed = overfill_backlog(client)
                assert elapsed < 20, elapsed
                wait("vanished replica is dropped", lambda: replicas(client) == 0)
        print("PASS: vanished ONLINE replica", flush=True)

        with source("full") as (client, port, _):
            with full_peer(port) as (_, _, flow, _):
                vanish(flow)
                # Keepalive finds it after 30 s if nothing was left to acknowledge.
                wait(
                    "vanished target is dropped",
                    lambda: replicas(client) == 0,
                    timeout=60,
                )
        print("PASS: vanished FULL target", flush=True)

        with source("paused") as (client, port, _):
            client.socket.settimeout(SILENCE_MS / 1000 * 3)
            with online_peer(port):
                # Reads nothing, but its kernel still acknowledges.
                try:
                    overfill_backlog(client)
                    raise AssertionError("writes ignored the retained backlog")
                except TimeoutError:
                    pass
                observer = Client(port)
                assert replicas(observer) == 1
                observer.close()
        print("PASS: paused replica", flush=True)


if __name__ == "__main__":
    main()
