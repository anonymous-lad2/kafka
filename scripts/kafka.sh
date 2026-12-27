#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd -- "${SCRIPT_DIR}/.." && pwd)"
cd "$ROOT_DIR"

# These scripts run the Kafka CLI inside the broker container, so they must use
# the INTERNAL listener. The host application uses localhost:19092.
BOOTSTRAP="${KAFKA_BOOTSTRAP:-kafka:29092}"
KAFKA_BIN="/opt/kafka/bin"

compose_exec() {
  docker compose exec -T kafka "$@"
}

kafka_tool() {
  local tool="$1"
  shift
  compose_exec "${KAFKA_BIN}/${tool}" --bootstrap-server "$BOOTSTRAP" "$@"
}

usage() {
  cat <<'EOF'
Usage: scripts/kafka.sh <command> [args]

Commands:
  topics                     List topics
  describe <topic>           Describe a topic
  create <topic> [parts]     Create a topic (default 3 partitions, RF 1)
  delete <topic>             Delete a topic
  produce <topic>            Interactive key:value console producer
  consume <topic> [group]    Console consumer from the beginning
  groups                     List consumer groups
  group <group>              Describe a consumer group (offsets + lag)
  offsets <topic>            Show log-end offsets per partition
  shell                      Open a shell in the broker container
EOF
}

command="${1:-help}"
if (($# > 0)); then shift; fi

case "$command" in
  topics)
    kafka_tool kafka-topics.sh --list
    ;;
  describe)
    topic="${1:?topic is required}"
    kafka_tool kafka-topics.sh --describe --topic "$topic"
    ;;
  create)
    topic="${1:?topic is required}"
    partitions="${2:-3}"
    kafka_tool kafka-topics.sh --create --if-not-exists --topic "$topic" --partitions "$partitions" --replication-factor 1
    ;;
  delete)
    topic="${1:?topic is required}"
    kafka_tool kafka-topics.sh --delete --topic "$topic"
    ;;
  produce)
    topic="${1:?topic is required}"
    kafka_tool kafka-console-producer.sh --topic "$topic" --property parse.key=true --property key.separator=:
    ;;
  consume)
    topic="${1:?topic is required}"
    group="${2:-}"
    args=(kafka-console-consumer.sh --topic "$topic" --from-beginning --property print.key=true --property key.separator=:)
    if [[ -n "$group" ]]; then
      args+=(--group "$group")
    fi
    kafka_tool "${args[@]}"
    ;;
  groups)
    kafka_tool kafka-consumer-groups.sh --list
    ;;
  group)
    group="${1:?group is required}"
    kafka_tool kafka-consumer-groups.sh --describe --group "$group"
    ;;
  offsets)
    topic="${1:?topic is required}"
    kafka_tool kafka-get-offsets.sh --topic "$topic"
    ;;
  shell)
    docker compose exec kafka bash
    ;;
  help|-h|--help)
    usage
    ;;
  *)
    echo "Unknown command: $command" >&2
    usage >&2
    exit 1
    ;;
esac
