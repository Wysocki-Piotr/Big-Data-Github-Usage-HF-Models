#!/usr/bin/env bash
# Starts cron in the foreground. Cron does not pass the container environment to jobs,
# so it is saved here and loaded by scripts/cron_run.sh.
set -euo pipefail
(umask 077; export -p > /run/bigdata.env)
crontab docker/scheduler/crontab
exec cron -f
