#!/usr/bin/env bash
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

set -euo pipefail

REPO_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
HOST_ARCH=$(uname -m)

case "$HOST_ARCH" in
  x86_64|amd64)
    PACKAGE_ARCH=x86_64
    BYPASS_MARCH=x86-64-v2
    ;;
  aarch64|arm64)
    PACKAGE_ARCH=aarch64
    BYPASS_MARCH=armv8-a+crc
    ;;
  *)
    echo "Unsupported packaging architecture: $HOST_ARCH" >&2
    exit 1
    ;;
esac

KERNEL_BYPASS=${LAVIK_PACKAGE_KERNEL_BYPASS:-OFF}
case "$KERNEL_BYPASS" in
  ON)
    PACKAGE_VARIANT=
    DEFAULT_MARCH=$BYPASS_MARCH
    ;;
  OFF)
    PACKAGE_VARIANT=-minimal
    DEFAULT_MARCH=
    ;;
  *)
    echo "LAVIK_PACKAGE_KERNEL_BYPASS must be ON or OFF" >&2
    exit 1
    ;;
esac
# Only the minimal job produces Admin for each architecture. Its local client
# must run on the same CPU baseline as the minimal server.
if [[ $# -gt 1 || ( $# -eq 1 && ( $1 != --with-admin || $KERNEL_BYPASS == ON ) ) ]]; then
  echo "Usage: package_release.sh [--with-admin] (Admin requires the minimal build)" >&2
  exit 1
fi
# Minimal passes an explicit empty cache value instead of inheriting CMake's
# native default or a previous build directory's CPU target. Bypass also
# needs the instruction set required by DPDK's inline headers.
PACKAGE_MARCH=${LAVIK_PACKAGE_MARCH-$DEFAULT_MARCH}
BUILD_DIR=${LAVIK_PACKAGE_BUILD_DIR:-$REPO_ROOT/build/package-$PACKAGE_ARCH$PACKAGE_VARIANT}
OUTPUT_DIR=${LAVIK_PACKAGE_OUTPUT_DIR:-$REPO_ROOT/dist}
BUILD_JOBS=${LAVIK_PACKAGE_JOBS:-$(nproc)}
VERSION=$(git -C "$REPO_ROOT" describe --tags --always --dirty --exclude=nightly)
VERSION=${VERSION//\//-}
REVISION=$(git -C "$REPO_ROOT" rev-parse HEAD)
VERSION_SUFFIX=-dev
RELEASE_TAG=${LAVIK_PACKAGE_TAG:-}
PROJECT_VERSION=$(sed -nE 's/^project\(lavik VERSION ([0-9]+\.[0-9]+\.[0-9]+) .*/\1/p' "$REPO_ROOT/CMakeLists.txt")
if [[ ! "$PROJECT_VERSION" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  echo "Cannot read the Lavik project version from CMakeLists.txt" >&2
  exit 1
fi
if [[ -n "$RELEASE_TAG" ]]; then
  # Tagged packages must identify the release in both filenames and binaries;
  # changing only the archive name would leave --version reporting -dev.
  tag_pattern='^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-([0-9A-Za-z-]+\.)*[0-9A-Za-z-]+)?$'
  if [[ ! "$RELEASE_TAG" =~ $tag_pattern ]]; then
    echo "LAVIK_PACKAGE_TAG must be vX.Y.Z or vX.Y.Z-prerelease" >&2
    exit 1
  fi
  TAG_VERSION=${RELEASE_TAG#v}
  BASE_VERSION=${TAG_VERSION%%-*}
  VERSION_SUFFIX=${TAG_VERSION#"$BASE_VERSION"}
  IFS=. read -ra identifiers <<<"${VERSION_SUFFIX#-}"
  for identifier in "${identifiers[@]}"; do
    if [[ "$identifier" =~ ^0[0-9]+$ ]]; then
      echo "Numeric prerelease identifiers must not have leading zeros" >&2
      exit 1
    fi
  done
  if [[ "$BASE_VERSION" != "$PROJECT_VERSION" ]]; then
    echo "Tag version $BASE_VERSION does not match CMake project version $PROJECT_VERSION" >&2
    exit 1
  fi
  if [[ "$(git -C "$REPO_ROOT" rev-parse "refs/tags/$RELEASE_TAG^{commit}")" != "$REVISION" ]]; then
    echo "Release tag must point to the checked-out commit" >&2
    exit 1
  fi
  VERSION=$RELEASE_TAG
elif [[ "${LAVIK_PACKAGE_VERSION:-}" == nightly ]]; then
  # The nearest historical tag is provenance, not the nightly binary version.
  # Follow CMake's numeric version across bumps; REVISION records the source.
  VERSION=$PROJECT_VERSION$VERSION_SUFFIX
fi
# CI keeps stable nightly asset names while VERSION/REVISION identify the
# actual source build inside the archive.
PACKAGE_VERSION=${LAVIK_PACKAGE_VERSION:-$VERSION}
if [[ -n "$RELEASE_TAG" ]]; then
  PACKAGE_VERSION=$RELEASE_TAG
fi
if [[ ! "$PACKAGE_VERSION" =~ ^[A-Za-z0-9._+-]+$ ]]; then
  echo "LAVIK_PACKAGE_VERSION must be a filename-safe version or channel" >&2
  exit 1
fi
PACKAGE_NAME=lavik-$PACKAGE_VERSION-linux-$PACKAGE_ARCH$PACKAGE_VARIANT
STAGE_DIR=$BUILD_DIR/$PACKAGE_NAME
APPS=(lavik lavik-meta lavik-ctl)

bypass_options=()
if [[ "$KERNEL_BYPASS" == ON ]]; then
  # Keep the existing virtual PMDs. NetVSC needs VMBus, and mlx5 needs
  # both the auxiliary bus and the common mlx5 driver.
  drivers=net/tap,net/ring,net/virtio,bus/vmbus,net/netvsc
  drivers+=,bus/auxiliary,common/mlx5,net/mlx5,net/mana
  bypass_options+=("-DBYCORF_DPDK_DRIVERS=$drivers")
  # Override cached opt-outs in a build directory reused for packaging.
  bypass_options+=(-DBYCORF_DPDK_STATIC_DEPS=ON)
  # SPDK's makefile otherwise defaults to -march=native independently of
  # Lavik's CMake flags. Its supported override also reaches recursive makes.
  export TARGET_ARCHITECTURE=${PACKAGE_MARCH:-$BYPASS_MARCH}
  SPDK_SOURCE=$REPO_ROOT/bycorf/third_party/spdk
  # Optional host packages can add transitive dependencies. In particular,
  # DPDK's libarchive firmware reader brings the system libxml2 back in.
  # Bycorf passes the pinned DPDK and SPDK pkg-config paths explicitly.
  export PKG_CONFIG_LIBDIR= PKG_CONFIG_PATH=
  # SPDK builds in its source tree and does not track changes to CPU flags.
  # Discard earlier objects so a local native build cannot enter this package.
  if [[ -f "$SPDK_SOURCE/mk/config.mk" ]]; then
    make -C "$SPDK_SOURCE" clean
  fi
fi

cmake -S "$REPO_ROOT" -B "$BUILD_DIR" \
  -DCMAKE_BUILD_TYPE=Release \
  -DBUILD_TESTING=OFF \
  -DLAVIK_KERNEL_BYPASS="$KERNEL_BYPASS" \
  "${bypass_options[@]}" \
  -DLAVIK_ENABLE_OPT=ON \
  -DLAVIK_MARCH="$PACKAGE_MARCH" \
  -DLAVIK_STATIC_CXX_RUNTIME=ON \
  -DLAVIK_VERSION_SUFFIX="$VERSION_SUFFIX"
cmake --build "$BUILD_DIR" --target "${APPS[@]}" -j"$BUILD_JOBS"

cmake -E remove_directory "$STAGE_DIR"
cmake -E make_directory "$STAGE_DIR"
for app in "${APPS[@]}"; do
  BINARY=$BUILD_DIR/$app
  if [[ ! -x "$BINARY" ]]; then
    echo "Release build did not produce $BINARY" >&2
    exit 1
  fi
  # Include indirect dependencies. For example, a cached DPDK configuration
  # with libarchive enabled can pull the system libxml2 back in.
  dependencies=$(ldd "$BINARY")
  if grep -Eq 'lib(xml2|ssl|crypto|stdc\+\+|gcc_s|numa|uuid|mana|mlx5|ibverbs|nl-3|nl-route-3)\.so' \
      <<<"$dependencies"; then
    echo "Packaging refused: $app requires a shared library meant to be static." >&2
    echo "$dependencies" >&2
    exit 1
  fi
  install -m 0755 "$BINARY" "$STAGE_DIR/$app"
  if command -v strip >/dev/null 2>&1; then
    strip --strip-unneeded "$STAGE_DIR/$app"
  fi
  "$STAGE_DIR/$app" --help >/dev/null 2>&1
done
if [[ "$KERNEL_BYPASS" == ON ]]; then
  # Meson can skip a requested PMD when a build dependency is missing.
  # Verify the driver's registration metadata survives the final strip.
  for driver in net_tap net_ring net_virtio net_netvsc mlx5_eth net_mana; do
    if ! LC_ALL=C grep -aFq "PMD_INFO_STRING= {\"name\": \"$driver\"" "$STAGE_DIR/lavik"; then
      echo "Packaging refused: missing DPDK driver $driver" >&2
      exit 1
    fi
  done
fi
install -m 0644 "$REPO_ROOT/LICENSE" "$STAGE_DIR/"
python3 "$REPO_ROOT/scripts/package_notices.py" \
  --build-dir "$BUILD_DIR" --output "$STAGE_DIR/THIRD_PARTY_NOTICES"
printf '%s\n' "$VERSION" >"$STAGE_DIR/VERSION"
printf '%s\n' "$REVISION" >"$STAGE_DIR/REVISION"

cmake -E make_directory "$OUTPUT_DIR"
write_archive() {
  local name=$1
  tar -C "$BUILD_DIR" -czf "$OUTPUT_DIR/$name.tar.gz" "$name"
  # Relative archive names make downloaded checksum files usable as-is.
  (cd "$OUTPUT_DIR" && sha256sum "$name.tar.gz" >"$name.tar.gz.sha256")
  echo "Release package: $OUTPUT_DIR/$name.tar.gz"
  cat "$OUTPUT_DIR/$name.tar.gz.sha256"
}
write_archive "$PACKAGE_NAME"

if [[ ${1:-} == --with-admin ]]; then
  admin_name=lavik-admin-$PACKAGE_VERSION-linux-$PACKAGE_ARCH
  admin_dir=$BUILD_DIR/$admin_name
  cmake -E remove_directory "$admin_dir"
  cmake -E make_directory "$admin_dir"
  # Direct connections use the local client. Keep its release metadata and
  # conservative native notices, but never append Node notices to the server.
  cp "$STAGE_DIR"/{lavik-ctl,LICENSE,THIRD_PARTY_NOTICES,VERSION,REVISION} "$admin_dir/"
  LAVIK_PACKAGE_ARCH=$PACKAGE_ARCH bash "$REPO_ROOT/scripts/package_admin.sh" "$admin_dir"
  write_archive "$admin_name"
fi

if [[ -n "$PACKAGE_MARCH" ]]; then
  echo "CPU baseline: -march=$PACKAGE_MARCH"
else
  echo "CPU baseline: compiler default (no explicit -march)"
fi
echo "Kernel bypass: $KERNEL_BYPASS"
if [[ "$KERNEL_BYPASS" == ON ]]; then
  echo "SPDK CPU target: $TARGET_ARCHITECTURE; DPDK uses its generic baseline"
fi
echo "Dynamic dependencies:"
for app in "${APPS[@]}"; do
  echo "$app:"
  ldd "$STAGE_DIR/$app"
done
