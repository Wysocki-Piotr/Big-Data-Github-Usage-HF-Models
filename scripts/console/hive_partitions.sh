#!/usr/bin/env bash
# Registers new partitions of the raw tables in Hive
set -euo pipefail
source "$(dirname "$0")/../lib.sh"
hive_tool -f /hive-sql/add_partitions.sql
