#!/usr/bin/env bash
# Runs one scheduled job: cron_run.sh <job name> <command...>
# Loads the container environment, does not start a job that is still running, writes logs/<job>/<date>.log
set -uo pipefail
job="$1"; shift
[ -f /run/bigdata.env ] && source /run/bigdata.env
cd "$(dirname "${BASH_SOURCE[0]}")/.."

mkdir -p "logs/${job}"
exec >> "logs/${job}/$(date -u +%F).log" 2>&1

exec 9> "/tmp/${job}.lock"
if ! flock -n 9; then
  echo "$(date -u +%FT%TZ) ${job}: the previous run is still working, skipped"
  exit 0
fi

echo "$(date -u +%FT%TZ) ${job}: start"
"$@"
code=$?
echo "$(date -u +%FT%TZ) ${job}: end, exit code ${code}"
exit "$code"
