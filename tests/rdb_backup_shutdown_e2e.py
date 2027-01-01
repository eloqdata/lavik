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

"""Check that an orderly shutdown gives up a background save."""

import os
from pathlib import Path
import signal
import sys
import tempfile
import time

from redis_follower_smoke import process


def wait_for_log(log, text):
    deadline = time.monotonic() + 20
    while text not in log.read_text():
        assert time.monotonic() < deadline, f"no {text!r} in\n{log.read_text()}"
        time.sleep(0.01)


def main():
    binary = os.path.abspath(sys.argv[1])
    with tempfile.TemporaryDirectory(prefix="lavik-rdb-shutdown-") as root:
        root = Path(root)
        hold = root / "hold"
        os.environ["LAVIK_RDB_OUTPUT_HOLD_FILE"] = str(hold)
        directory = root / "data"
        with process(
            binary, directory, "first", extra=("--rdb-read-concurrency", "4")
        ) as (client, _, log):
            for index in range(100):
                assert client.call("SET", f"key:{index}", "old") == "OK"
            assert client.call("SAVE") == "OK"
            dump = directory / "dump.rdb"
            before = dump.read_bytes()
            for index in range(100):
                assert client.call("SET", f"key:{index}", "new") == "OK"
            # Hold the save after its cut and ask for the shutdown meanwhile.
            hold.touch()
            assert client.call("BGSAVE") == "Background saving started"
            wait_for_log(log, "fault pause reached: LAVIK_RDB_OUTPUT_HOLD_FILE")
            info = client.call("INFO", "server")
            pid = next(
                int(line.partition(":")[2])
                for line in info.splitlines()
                if line.startswith("process_id:")
            )
            os.kill(pid, signal.SIGTERM)
            wait_for_log(log, "replication targets quiesced")
            hold.unlink()
            wait_for_log(log, "RDB backup failed: cancelled by shutdown")
            wait_for_log(log, "all storage buffers durably flushed")
            assert dump.read_bytes() == before
            assert not list(directory.glob(".dump.rdb.tmp.*"))
        with process(binary, directory, "second") as (client, _, _):
            for index in range(100):
                assert client.call("GET", f"key:{index}") == "new"


if __name__ == "__main__":
    main()
