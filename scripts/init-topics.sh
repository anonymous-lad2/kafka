#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd -- "${SCRIPT_DIR}/.." && pwd)"
cd "$ROOT_DIR"

# Runs inside the broker container, so use the INTERNAL listener.
BOOTSTRAP="${KAFKA_BOOTSTRAP:-kafka:29092}"
KAFKA_BIN="/opt/kafka/bin"

create_topic() {
  local topic="$1"
  local partitions="$2"
  docker compose exec -T kafka "${KAFKA_BIN}/kafka-topics.sh" \
    --bootstrap-server "$BOOTSTRAP" \
    --create --if-not-exists \
    --topic "$topic" \
    --partitions "$partitions" \
    --replication-factor 1
}

create_topic orders 3
create_topic orders.DLT 3

echo "Topics ready: orders (3 partitions), orders.DLT (3 partitions)"
