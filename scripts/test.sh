#!/bin/bash
## Copyright (c) 2026 Zaid Rahhawi
## SPDX-License-Identifier: MIT
## See LICENSE for license information.
# Runs the test suite against an ephemeral Kafka.
#
# Starts an `apache/kafka` container (a single KRaft node, plaintext, topics created on first
# use) through `docker` or `container`. If KAFKA_HOST is already set, uses that broker and starts
# nothing.
#
# The image advertises itself as localhost:9092, so the container must be published on host port
# 9092: a client is sent back to the advertised address after it bootstraps.
set -euo pipefail

if [[ -n "${KAFKA_HOST:-}" ]]; then
  exec swift test --parallel "$@"
fi

IMAGE=${KAFKA_IMAGE:-apache/kafka:4.1.0}
export KAFKA_HOST=localhost KAFKA_PORT=9092

RUNTIME=$(command -v docker || command -v container || true)
[[ -n "$RUNTIME" ]] || { echo "No container runtime found: install docker, or set KAFKA_HOST." >&2; exit 1; }
NAME=swift-events-kafka-test-$$
trap '"$RUNTIME" rm -f "$NAME" >/dev/null 2>&1 || true' EXIT
"$RUNTIME" run -d --name "$NAME" -p "$KAFKA_PORT:9092" "$IMAGE" >/dev/null

broker_ready() {
  "$RUNTIME" exec "$NAME" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list >/dev/null 2>&1
}

ready=false
for _ in $(seq 1 120); do
  if broker_ready; then
    ready=true
    break
  fi
  sleep 1
done

if [[ "$ready" != true ]]; then
  echo "Kafka did not accept connections within 120 seconds." >&2
  "$RUNTIME" logs "$NAME" >&2
  exit 1
fi

swift test --parallel "$@"
