#!/usr/bin/env bash
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8081}"
ENDPOINT="${1:-health}"

curl --fail --silent --show-error "${BASE_URL}/actuator/${ENDPOINT}"
printf '\n'
