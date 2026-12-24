#!/usr/bin/env python3
# Copyright (C) 2026 EloqData Inc.
# SPDX-License-Identifier: Apache-2.0

"""Deleting small values on a full device makes room for more deletions and writes.

The tombstone of a small value is almost as large as the value. Deletions at
random leave a little garbage in every block, and the space that they may use
runs out before any block has enough of it for the usual compaction.
"""

import argparse
from pathlib import Path
import random
import tempfile
import time

from full_device_delete_e2e import server

BLOCK = 8 * 1024 * 1024
BLOCKS = 80
BATCH = 200
# Long keys fill the device with few records.
KEY_BYTES = 2000


def key(number):
    return b"%08d" % number + b"k" * (KEY_BYTES - 8)


def stat(client, name):
    for line in client.batch([[b"INFO", b"STATS"]])[0].splitlines():
        if line.startswith(name.encode() + b":"):
            return int(line.split(b":", 1)[1])
    raise AssertionError(f"INFO STATS has no {name}")


class Keys:
    def __init__(self, client):
        self.client = client
        self.live = set()
        self.next = 0

    def add(self):
        """Writes new keys and returns how many were refused."""
        numbers = range(self.next, self.next + BATCH)
        self.next += BATCH
        replies = self.client.batch([[b"SET", key(n), b"%d" % n] for n in numbers])
        for number, reply in zip(numbers, replies):
            if reply == b"OK":
                self.live.add(number)
            else:
                assert b"disk space" in reply, reply
        return BATCH - replies.count(b"OK")

    def delete(self, numbers):
        """Returns the keys whose deletion was refused."""
        refused = []
        for first in range(0, len(numbers), BATCH):
            batch = numbers[first : first + BATCH]
            replies = self.client.batch([[b"DEL", key(n)] for n in batch])
            for number, reply in zip(batch, replies):
                if reply == b"1":
                    self.live.remove(number)
                else:
                    assert b"disk space" in reply, reply
                    refused.append(number)
            if refused:
                return refused + numbers[first + BATCH :]
        return refused

    def verify(self):
        assert self.client.batch([[b"DBSIZE"]]) == [b"%d" % len(self.live)]
        # Every deleted key, but only some of the live ones, which need a read.
        numbers = [n for n in range(self.next) if n not in self.live or n % 20 == 0]
        for first in range(0, len(numbers), BATCH):
            batch = numbers[first : first + BATCH]
            replies = self.client.batch([[b"GET", key(n)] for n in batch])
            for number, reply in zip(batch, replies):
                expected = b"%d" % number if number in self.live else None
                assert reply == expected, (number, reply, expected)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("server")
    binary = parser.parse_args().server
    with tempfile.TemporaryDirectory(prefix="lavik-full-device-") as directory:
        path = Path(directory)
        with (path / "data").open("wb") as disk:
            disk.truncate(BLOCKS * BLOCK)
        with server(binary, path, workers=2) as client:
            keys = Keys(client)
            while not keys.add():
                pass
            total = len(keys.live)
            assert client.batch([[b"TOMBRAIDER", b"OFF"]]) == [b"OK"]
            victims = random.Random(1).sample(sorted(keys.live), total // 5)
            refused = keys.delete(victims)
            # Otherwise this test does not reach the state that it is about.
            assert len(refused) > total // 10, (len(refused), total)
            time.sleep(3)
            refused = keys.delete(refused)
            assert len(refused) > total // 10, (len(refused), total)

            assert client.batch([[b"TOMBRAIDER", b"ON"]]) == [b"OK"]
            deadline = time.monotonic() + 240
            while refused:
                assert time.monotonic() < deadline, (len(refused), total)
                time.sleep(0.2)
                refused = keys.delete(refused)
            # Most of what the deletions freed can be written again.
            goal = keys.next + total // 8
            while keys.next < goal:
                assert time.monotonic() < deadline, (keys.next, goal)
                if keys.add():
                    keys.next -= BATCH
                    time.sleep(0.2)
            assert stat(client, "tomb_raider_space_rounds") > 0
            keys.verify()
        with server(binary, path, workers=2) as client:
            keys.client = client
            keys.verify()


if __name__ == "__main__":
    main()
