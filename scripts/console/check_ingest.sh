#!/usr/bin/env bash
# Compares the number of Kafka messages with the rows in the raw tables (integration stage 3).
# Expected: rows = unique IDs, and rows <= messages (the difference is the removed duplicates).
# Run it when kafka_lag.sh shows LAG 0 and at least 6 minutes have passed (NiFi merges files for 5 minutes).
set -euo pipefail
source "$(dirname "$0")/../lib.sh"

messages() { kafka_tool kafka-get-offsets --topic "$1" | awk -F: '{ sum += $3 } END { print sum + 0 }'; }

bash scripts/console/hive_partitions.sh
echo "Messages ever sent to gh-events-filtered:  $(messages gh-events-filtered)"
echo "Messages ever sent to hf-models-snapshots: $(messages hf-models-snapshots)"
echo "Messages ever sent to ingest-dlq:          $(messages ingest-dlq)"
hive_tool -e "SELECT count(*) AS gh_rows, count(DISTINCT event_id) AS unique_events FROM raw.gh_events"
hive_tool -e "SELECT snapshot_date, count(*) AS hf_rows, count(DISTINCT model_id) AS unique_models FROM raw.hf_snapshots GROUP BY snapshot_date"
