# Copyright (C) 2026 EloqData Inc. SPDX-License-Identifier: Apache-2.0
# The demo RESP client and the checkout's Compose Admin both need Node.
# Server archives are independent of the management machine's runtime.
FROM node:24.15.0-bookworm-slim AS node
FROM ubuntu:24.04
RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates curl openssh-client python3 redis-tools util-linux \
      libstdc++6 libnuma1 libuuid1 \
    && rm -rf /var/lib/apt/lists/*
COPY --from=node /usr/local/bin/node /usr/local/bin/node
RUN node --version
