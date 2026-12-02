# Copyright (C) 2026 EloqData Inc.
# SPDX-License-Identifier: Apache-2.0

import os
import subprocess
from contextlib import contextmanager


@contextmanager
def loop_device(image, node, *options):
    """Expose a disposable image through a private block device node."""
    privileged = [] if os.geteuid() == 0 else ["sudo", "-n"]
    loop = subprocess.check_output(
        [*privileged, "losetup", "--find", "--show", *options, image], text=True
    ).strip()
    try:
        device = os.stat(loop).st_rdev
        subprocess.run(
            [
                *privileged,
                "mknod",
                "-m",
                "666",
                node,
                "b",
                str(os.major(device)),
                str(os.minor(device)),
            ],
            check=True,
        )
        yield node
    finally:
        subprocess.run([*privileged, "losetup", "-d", loop], check=True)
