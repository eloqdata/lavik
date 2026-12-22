#!/bin/sh
# Copyright (C) 2026 EloqData Inc.
# SPDX-License-Identifier: Apache-2.0

# Check the toolchain only for targets that actually invoke Go. Older launchers
# can ignore GOTOOLCHAIN, so verify the selected version before compiling.
set -eu
launcher=$1
shift
if ! version=$("$launcher" env GOVERSION); then
  echo "Cannot run $launcher with $GOTOOLCHAIN. Install Go or set -DLAVIK_GO_EXECUTABLE=/path/to/go." >&2
  exit 1
fi
if [ "$version" != "$GOTOOLCHAIN" ]; then
  echo "This target requires $GOTOOLCHAIN, found $version." >&2
  exit 1
fi
exec "$launcher" "$@"
