#!/bin/bash
## Copyright (c) 2026 Zaid Rahhawi
## SPDX-License-Identifier: MIT
## See LICENSE for license information.
# Runs the test suite against an ephemeral Valkey.
#
# Starts a `valkey/valkey` container (one standalone server, no TLS, no password) through
# `docker` or `container`. If VALKEY_HOST is already set, uses that server and starts nothing.
#
# Valkey advertises no address of its own, so any free host port works: set VALKEY_PORT to move
# off 6379.
set -euo pipefail

if [[ -n "${VALKEY_HOST:-}" ]]; then
  exec swift test --parallel "$@"
fi

IMAGE=${VALKEY_IMAGE:-valkey/valkey:9-alpine}
export VALKEY_HOST=localhost VALKEY_PORT=${VALKEY_PORT:-6379}

RUNTIME=$(command -v docker || command -v container || true)
[[ -n "$RUNTIME" ]] || { echo "No container runtime found: install docker, or set VALKEY_HOST." >&2; exit 1; }
NAME=swift-events-valkey-test-$$
trap '"$RUNTIME" rm -f "$NAME" >/dev/null 2>&1 || true' EXIT
"$RUNTIME" run -d --name "$NAME" -p "$VALKEY_PORT:6379" "$IMAGE" >/dev/null

server_ready() {
  "$RUNTIME" exec "$NAME" valkey-cli ping >/dev/null 2>&1
}

ready=false
for _ in $(seq 1 30); do
  if server_ready; then
    ready=true
    break
  fi
  sleep 1
done

if [[ "$ready" != true ]]; then
  echo "Valkey did not accept connections within 30 seconds." >&2
  "$RUNTIME" logs "$NAME" >&2
  exit 1
fi

swift test --parallel "$@"
