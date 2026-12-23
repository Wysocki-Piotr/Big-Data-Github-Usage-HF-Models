#!/usr/bin/env bash
# Shows how many messages the HDFS writers have not read yet (column LAG)
set -euo pipefail
source "$(dirname "$0")/../lib.sh"
for group in hdfs-writer-gh hdfs-writer-hf; do
  kafka_tool kafka-consumer-groups --describe --group "$group"
done
