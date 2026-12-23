#!/usr/bin/env bash
# Creates the HBase namespace and the tables that do not exist yet, from scripts/console/hbase_create.hbase.
set -euo pipefail
source "$(dirname "$0")/lib.sh"

commands="$(grep -E "^create" scripts/console/hbase_create.hbase)"
existing=""
for attempt in $(seq 1 20); do
  # The region server may need a moment before the shell can answer
  if existing="$(printf 'list_namespace\nlist\n' | hbase_shell 2>&1)"; then break; fi
  if [ "$attempt" = 20 ]; then echo "$existing" >&2; exit 1; fi
  sleep 10
done

todo=""
while IFS= read -r command; do
  name="$(sed -E "s/^create[a-z_]* '([^']+)'.*/\1/" <<< "$command")"
  # A table is printed as "bigdata:model_daily", the namespace as "bigdata"
  if grep -qx "[[:space:]]*${name}[[:space:]]*" <<< "$existing"; then
    echo "$name already exists"
  else
    todo+="$command"$'\n'
  fi
done <<< "$commands"

if [ -n "$todo" ]; then printf '%s' "$todo" | hbase_shell; fi
echo "HBase is ready"
