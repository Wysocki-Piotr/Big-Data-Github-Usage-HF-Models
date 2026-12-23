#!/usr/bin/env bash
# Prepares an empty environment: directories, Kafka topics, HDFS, Hive tables, NiFi flow.
# Runs in the "init" container after "docker compose up". Every step can be repeated safely.
set -euo pipefail
source "$(dirname "$0")/lib.sh"

echo "== Directories shared with NiFi"
mkdir -p inbox/gh inbox/hf errors logs/nifi data/state data/hf_snapshots
# NiFi runs as user 1000 and must be able to delete files from the inbox and write errors and logs
chmod 777 inbox inbox/gh inbox/hf errors logs/nifi

echo "== Kafka topics"
bash scripts/console/kafka_topics.sh create

echo "== HDFS"
hdfs_tool dfsadmin -safemode wait
hdfs_tool dfs -mkdir -p /tmp /user/hive /warehouse/raw.db/gh_events /warehouse/raw.db/hf_snapshots \
  /warehouse/curated.db /warehouse/analytics.db
hdfs_tool dfs -chmod 1777 /tmp

echo "== Hive tables"
hive_tool -f /hive-sql/create_tables.sql

echo "== NiFi flow"
python3 nifi/build_flow.py

echo "== Ready"
