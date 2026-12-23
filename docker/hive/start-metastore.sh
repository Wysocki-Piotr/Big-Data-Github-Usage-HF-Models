#!/usr/bin/env bash
# Creates the metastore schema on the first start, then runs the metastore.
set -euo pipefail

if ! /opt/hive/bin/schematool -dbType postgres -info; then
  /opt/hive/bin/schematool -dbType postgres -initSchema
fi
exec /opt/hive/bin/hive --skiphadoopversion --skiphbasecp --service metastore
