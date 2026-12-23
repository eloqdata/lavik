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

"""A lease grant that overtakes a queued directive must not lose it.

Creation sends the primary one source authorization per replica. The first
lease grant stops directive dispatch. An authorization that waits for its
turn at that moment has to be delivered again, or creation never finishes.
"""

import os
import sys
import tempfile
from pathlib import Path

import gate_cluster_create as C
import harness as H
from gate_data_control import DataProcess

HOLD = "LAVIK_TEST_META_HOLD_LAST_AUTHORIZATION"


def write_manifest(path, nodes, meta):
    lines = ["schema_version = 1", 'client_mode = "cluster"', ""]
    lines += C.meta_manifest_lines(meta)
    for node in nodes:
        lines += [
            "[[data_nodes]]",
            f'id = "{node.node_id}"',
            f'client_endpoint = "{node.advertised_endpoint}"',
            "",
        ]
    replicas = ", ".join(f'"{node.node_id}"' for node in nodes[1:])
    lines += [
        "[[groups]]",
        'id = "group-1"',
        f'primary = "{nodes[0].node_id}"',
        f"replicas = [{replicas}]",
        "",
        "[[slot_ranges]]",
        "first = 0",
        "last = 16383",
        'group = "group-1"',
    ]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def run(root):
    (root / "meta").mkdir()
    meta = H.Node(C.META, str(root / "meta"), 1, args=C.creation_raft_args())
    nodes = [
        DataProcess(
            C.DATA,
            str(root / f"data-{index}"),
            f"{index + 1:040x}",
            f"127.0.0.1:{meta.data_control_port}",
            environment={**os.environ, HOLD: "1"} if index == 0 else None,
        )
        for index in range(3)
    ]
    manifest = root / "cluster.toml"
    write_manifest(manifest, nodes, meta)
    try:
        meta.start(initial_cluster_manifest=str(manifest))
        meta.wait_leader()
        for node in nodes:
            node.start(wait_ready=False)
        C.command(
            os.environ.copy(),
            [
                C.CTL,
                "cluster-create",
                "--manifest",
                str(manifest),
                "--socket",
                meta.ctl_path,
                "--yes",
            ],
        )
        C.wait_cluster_ready(meta, "creation with an overtaken authorization", 60)
        log = Path(nodes[0].log_path).read_text(errors="replace")
        # Without these lines the run did not meet the race it is about.
        assert "injected hold of the last source authorization" in log
        assert "lease installation overtook queued directive admission" in log
    except Exception:
        H.dump_node_logs([meta])
        for node in nodes:
            print(node.log_tail(lines=60), file=sys.stderr)
        raise
    finally:
        for node in nodes:
            node.force_kill()
        meta.force_kill()


def main():
    C.META, C.DATA, C.CTL, C.REDIS_CLI = map(os.path.abspath, sys.argv[1:5])
    if not C.has_fault(C.DATA, HOLD.encode()):
        sys.exit(77)
    H.set_tag("directive-admission")
    with tempfile.TemporaryDirectory(
        prefix="lavik-meta-admission-", dir=os.environ.get("LAVIK_TEST_DATA_DIR")
    ) as directory:
        run(Path(directory))
    H.log("PASS")


if __name__ == "__main__":
    main()
