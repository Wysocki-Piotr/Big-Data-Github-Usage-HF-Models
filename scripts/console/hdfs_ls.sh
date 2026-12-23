#!/usr/bin/env bash
# Shows the size of the raw tables, the newest partitions and the state of HDFS
set -euo pipefail
source "$(dirname "$0")/../lib.sh"
hdfs_tool dfs -du -s -h /warehouse/raw.db/gh_events /warehouse/raw.db/hf_snapshots
hdfs_tool dfs -count /warehouse/raw.db/gh_events /warehouse/raw.db/hf_snapshots
for table in gh_events hf_snapshots; do
  hdfs_tool dfs -ls "/warehouse/raw.db/${table}" | tail -n 5
done
hdfs_tool dfsadmin -report
