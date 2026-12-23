#!/usr/bin/env bash
# Kafka topics: kafka_topics.sh create | describe | peek <topic> [number of messages]
set -euo pipefail
source "$(dirname "$0")/../lib.sh"

WEEK_MS=604800000

case "${1:-}" in
  create)
    for topic in gh-events-filtered:3 hf-models-snapshots:3 ingest-dlq:1; do
      kafka_tool kafka-topics --create --if-not-exists --topic "${topic%:*}" --partitions "${topic#*:}" \
        --replication-factor 1 --config retention.ms="$WEEK_MS"
    done
    ;;
  describe)
    kafka_tool kafka-topics --describe
    ;;
  peek)
    kafka_tool kafka-console-consumer --topic "${2:?topic name is required}" --from-beginning \
      --max-messages "${3:-3}" --timeout-ms 20000 --property print.key=true
    ;;
  *)
    grep '^# Kafka topics' "scripts/console/kafka_topics.sh"; exit 2
    ;;
esac
