#!/usr/bin/env python3
# Copyright (C) 2026 EloqData Inc.
# SPDX-License-Identifier: Apache-2.0
"""Exercise the Bycorf probe against disposable loopback object services."""

import argparse
import base64
import os
import secrets
import subprocess
import tempfile
import time
from contextlib import ExitStack, contextmanager
from http.client import HTTPConnection, HTTPException
from pathlib import Path

import boto3
from azure.storage.blob import BlobServiceClient
from botocore.config import Config


@contextmanager
def service(image, port, credentials, ready_path, ready_statuses, *command):
    # Only the ID returned for this run may be removed. Docker chooses a free
    # loopback port and --rm discards the anonymous data volume on shutdown.
    args = ["docker", "run", "--rm", "-d", "-p", f"127.0.0.1::{port}"]
    for name in credentials:
        args.extend(["-e", name])
    ident = subprocess.check_output(
        [*args, image, *command], env=os.environ | credentials, text=True
    ).strip()
    try:
        binding = subprocess.check_output(
            ["docker", "port", ident, f"{port}/tcp"], text=True
        ).strip()
        local_port = int(binding.rsplit(":", 1)[1])
        deadline = time.monotonic() + 30
        while True:
            connection = HTTPConnection("127.0.0.1", local_port, timeout=1)
            try:
                connection.request("GET", ready_path)
                if connection.getresponse().status in ready_statuses:
                    break
            except (OSError, HTTPException):
                pass
            finally:
                connection.close()
            if time.monotonic() >= deadline:
                raise TimeoutError(f"{image} did not become ready")
            time.sleep(0.1)
        yield local_port
    finally:
        subprocess.run(
            ["docker", "rm", "-f", ident], check=True, stdout=subprocess.DEVNULL
        )


@contextmanager
def test_storage_paths(size_mib, extra_targets=(), *, files=(), sectors_4k=()):
    # Each path gets a fresh image. Loop devices use private nodes so tests
    # never change permissions on a shared /dev/loopN.
    with tempfile.TemporaryDirectory() as directory, ExitStack() as cleanup:
        nodes = []
        privileged = [] if os.geteuid() == 0 else ["sudo", "-n"]
        sizes = (size_mib, size_mib, *extra_targets)
        for index, device_size in enumerate(sizes):
            name = "source" if index == 0 else f"target{index}"
            image = Path(directory) / f"{name}.img"
            with image.open("xb") as f:
                f.truncate(device_size * 1024 * 1024)
            if index in files:
                nodes.append(image)
                continue
            sector = "4096" if index in sectors_4k else "512"
            loop = subprocess.check_output(
                [
                    *privileged,
                    "losetup",
                    "--sector-size",
                    sector,
                    "--find",
                    "--show",
                    image,
                ],
                text=True,
            ).strip()
            cleanup.callback(
                subprocess.run, [*privileged, "losetup", "-d", loop], check=True
            )
            device = os.stat(loop).st_rdev
            node = Path(directory) / name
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
            nodes.append(node)
        yield nodes


def run_probe(binary, provider, port, container, account, secret, mode):
    cases = (
        ("committed", "participant-failure", "decision-failure", "decision-ack-lost")
        if mode == "tx"
        else (None,)
    )
    for case in cases:
        with ExitStack() as cleanup:
            devices = (
                cleanup.enter_context(
                    test_storage_paths(256)
                    if case
                    else test_storage_paths(
                        192, (128, 128), files=(1, 2, 3) if provider == "s3" else ()
                    )
                )
                if mode
                else []
            )
            subprocess.run(
                [binary, provider, str(port), *devices, *([case] if case else [])],
                input=f"{container}\n{account}\n{secret}\n",
                text=True,
                check=True,
                timeout=60 if mode else 45,
            )
        if case:
            print(f"{provider}: {case} transaction cold recovery passed", flush=True)
    if mode == "raw":
        print(
            f"{provider}: generation layout reload, one-to-three-device restore, gap and CRC checks passed",
            flush=True,
        )
    elif not mode:
        print(
            f"{provider}: signed binary PUT/GET, conditional overwrite, paginated prefix list, signature rejection and DELETE passed",
            flush=True,
        )


def rustfs(binary, mode):
    key = secrets.token_hex(12).upper()
    secret = secrets.token_hex(24)
    with service(
        "rustfs/rustfs:1.0.0",
        9000,
        {"RUSTFS_ACCESS_KEY": key, "RUSTFS_SECRET_KEY": secret},
        "/health/ready",
        {200},
        "/data",
    ) as port:
        client = boto3.client(
            "s3",
            endpoint_url=f"http://127.0.0.1:{port}",
            region_name="us-east-1",
            aws_access_key_id=key,
            aws_secret_access_key=secret,
            config=Config(
                signature_version="s3v4",
                s3={"addressing_style": "path"},
                proxies={},
                connect_timeout=2,
                read_timeout=5,
            ),
        )
        bucket = "lavik-probe"
        client.create_bucket(Bucket=bucket)
        if mode in ("live", "restore"):
            from server_probe import exercise

            def keys(prefix):
                pages = client.get_paginator("list_objects_v2").paginate(
                    Bucket=bucket, Prefix=prefix
                )
                return [
                    item["Key"] for page in pages for item in page.get("Contents", [])
                ]

            with test_storage_paths(
                512,
                (80, 256, 512, 512) if mode == "restore" else (),
                files=(0, 1, 2, 4),
                sectors_4k=(5,),
            ) as devices:
                exercise(
                    binary,
                    "s3",
                    port,
                    bucket,
                    key,
                    secret,
                    devices,
                    keys,
                    lambda k: client.delete_object(Bucket=bucket, Key=k),
                    lambda k: client.get_object(Bucket=bucket, Key=k)["Body"].read(),
                    lambda k, v: client.put_object(Bucket=bucket, Key=k, Body=v),
                    mode == "restore",
                )
        else:
            run_probe(binary, "s3", port, bucket, key, secret, mode)


def azurite(binary, mode):
    account = "lavikprobe"
    key = base64.b64encode(secrets.token_bytes(32)).decode()
    with service(
        "mcr.microsoft.com/azure-storage/azurite:3.35.0",
        10000,
        {"AZURITE_ACCOUNTS": f"{account}:{key}"},
        "/lavikprobe/probe/uncreated",
        {403, 404},
        "azurite-blob",
        "--blobHost",
        "0.0.0.0",
    ) as port:
        client = BlobServiceClient(
            f"http://127.0.0.1:{port}/{account}",
            credential=key,
            api_version="2023-11-03",
            use_env_settings=False,
        )
        container = client.create_container("lavik-probe")
        if mode in ("live", "restore"):
            from server_probe import exercise

            with test_storage_paths(
                512,
                (80, 256, 512, 512) if mode == "restore" else (),
                files=(2, 3, 5),
                sectors_4k=(1, 4),
            ) as devices:
                exercise(
                    binary,
                    "azure",
                    port,
                    container.container_name,
                    account,
                    key,
                    devices,
                    lambda p: [
                        blob.name for blob in container.list_blobs(name_starts_with=p)
                    ],
                    container.delete_blob,
                    lambda k: container.download_blob(k).readall(),
                    lambda k, v: container.upload_blob(k, v, overwrite=True),
                    mode == "restore",
                )
        else:
            run_probe(
                binary, "azure", port, container.container_name, account, key, mode
            )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "binary", help="path to the object client or record block probe"
    )
    parser.add_argument("--provider", choices=("s3", "azure", "both"), default="both")
    probes = parser.add_mutually_exclusive_group()
    probes.add_argument(
        "--raw-blocks",
        dest="mode",
        action="store_const",
        const="raw",
        help="run lavik_record_block_probe from one source to three new target disks",
    )
    probes.add_argument("--restore", dest="mode", action="store_const", const="restore")
    probes.add_argument("--live", dest="mode", action="store_const", const="live")
    probes.add_argument(
        "--tx-blocks",
        dest="mode",
        action="store_const",
        const="tx",
        help="run lavik_transaction_block_probe with fresh devices for each outcome",
    )
    args = parser.parse_args()
    args.binary = str(Path(args.binary).resolve(strict=True))
    if args.provider in ("s3", "both"):
        rustfs(args.binary, args.mode)
    if args.provider in ("azure", "both"):
        azurite(args.binary, args.mode)
