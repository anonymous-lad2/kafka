#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd -- "${SCRIPT_DIR}/.." && pwd)"
cd "$ROOT_DIR"

# Runs inside the broker container, so use the INTERNAL listener.
BOOTSTRAP="${KAFKA_BOOTSTRAP:-kafka:29092}"
KAFKA_BIN="/opt/kafka/bin"
TOPIC="smoke-$(date +%s)-$$"
GROUP="smoke-group-${TOPIC}"

cleanup() {
  docker compose exec -T kafka "${KAFKA_BIN}/kafka-consumer-groups.sh" \
    --bootstrap-server "$BOOTSTRAP" --delete --group "$GROUP" >/dev/null 2>&1 || true
  docker compose exec -T kafka "${KAFKA_BIN}/kafka-topics.sh" \
    --bootstrap-server "$BOOTSTRAP" --delete --topic "$TOPIC" >/dev/null 2>&1 || true
}
trap cleanup EXIT

if ! docker compose exec -T kafka true >/dev/null 2>&1; then
  echo "Kafka is not running. Run 'make up' first." >&2
  exit 1
fi

echo "Creating ${TOPIC}..."
docker compose exec -T kafka "${KAFKA_BIN}/kafka-topics.sh" \
  --bootstrap-server "$BOOTSTRAP" \
  --create --topic "$TOPIC" --partitions 1 --replication-factor 1 >/dev/null

echo "Producing 3 keyed records..."
printf 'order-1:created\norder-2:created\norder-3:created\n' |
  docker compose exec -T kafka "${KAFKA_BIN}/kafka-console-producer.sh" \
    --bootstrap-server "$BOOTSTRAP" \
    --topic "$TOPIC" \
    --property parse.key=true \
    --property key.separator=: >/dev/null

echo "Consuming from the beginning..."
if ! output="$(
  timeout 30s docker compose exec -T kafka "${KAFKA_BIN}/kafka-console-consumer.sh" \
    --bootstrap-server "$BOOTSTRAP" \
    --topic "$TOPIC" \
    --from-beginning \
    --max-messages 3 \
    --group "$GROUP" \
    --property print.key=true \
    --property key.separator=: 2>/dev/null
)"; then
  echo "Smoke test failed: consumer timed out or exited with an error." >&2
  exit 1
fi

for key in order-1 order-2 order-3; do
  if ! grep -q "^${key}:" <<<"$output"; then
    echo "Smoke test failed: missing ${key}" >&2
    echo "--- consumer output ---" >&2
    echo "$output" >&2
    exit 1
  fi
done

echo "SMOKE OK: broker, producer, consumer, and keyed records work."
