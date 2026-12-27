#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd -- "${SCRIPT_DIR}/.." && pwd)"
cd "$ROOT_DIR"

docker compose down -v --remove-orphans
docker compose up -d --wait
./scripts/init-topics.sh

echo "Reset complete. Kafka UI: http://localhost:${KAFKA_UI_PORT:-18090}"
