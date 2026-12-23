#!/usr/bin/env bash
# Runs the daily Spark jobs from config/spark_jobs.txt one after another.
#
#   run_spark_jobs.sh                      # for yesterday (UTC); run by cron
#   run_spark_jobs.sh 2026-04-15           # for a chosen day
#   run_spark_jobs.sh 2026-04-15 --force   # also the jobs that already succeeded
#
# Every job gets "--date YYYY-MM-DD". A successful job leaves logs/spark/<date>/<job>._SUCCESS,
# so after a failure the next run continues with the job that failed.
set -euo pipefail
source "$(dirname "$0")/lib.sh"

day="${1:-$(date -u -d yesterday +%F)}"
force="${2:-}"
if ! [[ "$day" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; then echo "Wrong date: $day" >&2; exit 2; fi

container="${SPARK_CONTAINER:-bigdata-spark-master}"
read -r -a submit_args <<< "${SPARK_SUBMIT_ARGS:-}"
logs="logs/spark/${day}"
mkdir -p "$logs"

mapfile -t jobs < <(sed -E 's/#.*//; s/[[:space:]]+$//' config/spark_jobs.txt | grep -v '^$' || true)
if [ "${#jobs[@]}" -eq 0 ]; then
  echo "config/spark_jobs.txt has no jobs yet"
  exit 0
fi

bash scripts/console/hive_partitions.sh

for job in "${jobs[@]}"; do
  name="$(basename "$job" .py)"
  if [ -f "${logs}/${name}._SUCCESS" ] && [ "$force" != "--force" ]; then
    echo "${name}: already done for ${day}"
    continue
  fi
  rm -f "${logs:?}/${name:?}._SUCCESS"
  echo "${name}: start"
  if docker exec "$container" /opt/spark/bin/spark-submit "${submit_args[@]}" \
      "/project/spark/jobs/${job}" --date "$day" < /dev/null > "${logs}/${name}.log" 2>&1; then
    touch "${logs}/${name}._SUCCESS"
    echo "${name}: done"
  else
    echo "${name}: failed, see ${logs}/${name}.log; the next jobs were not started" >&2
    exit 1
  fi
done
