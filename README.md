# Big-Data-Github-Usage-HF-Models

How open models from Hugging Face are used on GitHub: a local Big Data pipeline from raw events to random reads of the results.

```
GH Archive ──(hourly script)──┐
                              ├─► NiFi ─► Kafka ─► NiFi ─► HDFS + Hive ─► Spark ─► HBase
Hugging Face API ──(daily)────┘                            raw.*          curated.*
                                                                          analytics.*
```

## Requirements

- Docker with Compose 2.20 or newer (Docker Desktop on Windows and macOS) and an x86-64 processor.
- 20 GB of memory for Docker, or 16 GB without HBase. On Windows set `memory=20GB` under `[wsl2]` in `%USERPROFILE%\.wslconfig`, then run `wsl --shutdown`.
- About 30 GB of free disk space.

## Start from zero

Run all commands in the main folder of the repository. Dates and times are in UTC.

### 1. Create the settings file

```bash
cp .env.example .env
```

Optional changes in `.env`:

- `HF_TOKEN`: a Hugging Face token. Add it before the first start, because the NiFi flow is built with it.
- `COMPOSE_PROFILES=` (empty): starts without HBase, which saves about 3.5 GB of memory. The last daily Spark job, the export to HBase, then ends with an error.

### 2. Start the environment

```bash
docker compose up -d --build
```

The first start takes several minutes. Then check that the setup finished:

```bash
docker compose logs init hbase-init
```

Expected: `== Ready` and, with HBase, `HBase is ready`. After an error, fix the cause and run the first command again.

From now on new GitHub events are downloaded every hour and a Hugging Face snapshot every day.

### 3. Load the GitHub data from March to May 2026

```bash
docker compose exec -d scheduler bash scripts/cron_run.sh gh_backfill python3 scripts/gh_archive.py backfill --from 2026-03-01 --to 2026-05-31
```

It works in the background, downloads about 80 GB and takes about 8 hours. The computer must not go to sleep. After a break run the same command: it continues from the last hour.

Progress (the number grows to 2208 hours):

```bash
docker compose exec scheduler bash -c "tail -n 3 logs/gh_backfill/*.log; grep -cE '^2026-0[345]-' data/state/gh_done.txt"
```

### 4. Check the raw data

Wait until `LAG` is 0 for all partitions, and then 6 more minutes:

```bash
docker compose exec scheduler bash scripts/console/kafka_lag.sh
```

Compare Kafka with Hive. This also registers the new partitions:

```bash
docker compose exec scheduler bash scripts/console/check_ingest.sh
```

Expected: `gh_rows` = `unique_events`, `hf_rows` = `unique_models`, no messages on `ingest-dlq`. The dates of the Hugging Face snapshots in this result are needed in the next step.

### 5. Run the Spark jobs

Models from the newest snapshot (put its date here):

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit /project/spark/jobs/curated_hf_models.py --date 2026-12-29
```

GitHub events matched with the models:

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit /project/spark/jobs/curated_gh_model_mentions.py --from 2026-03-01 --to 2026-05-31
```

Mentions of each family and model, by day:

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit /project/spark/jobs/analytics_model_daily.py --from 2026-03-01 --to 2026-05-31
```

Issues that describe a technical problem:

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit /project/spark/jobs/curated_gh_issue_problems.py --from 2026-03-01 --to 2026-05-31
```

Number of these issues for each family and model, by day:

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit /project/spark/jobs/analytics_model_issues.py --from 2026-03-01 --to 2026-05-31
```

Ranking of families and models for the whole period:

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit /project/spark/jobs/analytics_model_issue_ranking.py --from 2026-03-01 --to 2026-05-31
```

Problem issues for each weight format, by day:

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit /project/spark/jobs/analytics_format_issues.py --from 2026-03-01 --to 2026-05-31
```

Ranking of weight formats for the whole period:

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit /project/spark/jobs/analytics_format_issue_ranking.py --from 2026-03-01 --to 2026-05-31
```

Days from the publication of a model to its first mention on GitHub:

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit /project/spark/jobs/analytics_model_adoption.py --from 2026-03-01 --to 2026-05-31
```

Days with an unusual number of new branches and repositories of a family:

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit /project/spark/jobs/analytics_anomalies.py --from 2026-03-01 --to 2026-05-31
```

Copy of the results in HBase, which must be running:

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit /project/spark/jobs/export_to_hbase.py --from 2026-03-01 --to 2026-05-31
```

Run the jobs in this order. Each one can be repeated: it replaces the results of the chosen days.

### 6. See the results

```bash
docker compose exec spark-master /opt/spark/bin/spark-sql -e "SELECT position, name, issues, issues_without_bots FROM analytics.model_issue_ranking WHERE level = 'family' AND category = 'all' ORDER BY position LIMIT 20"
```

One result by its key from HBase, without Spark:

```bash
docker compose exec scheduler python3 scripts/hbase_read.py get format_issues "gguf#20260415"
docker compose exec scheduler python3 scripts/hbase_read.py scan model_daily "family:qwen#"
```

All keys are described in `docs/data_analysis_conclusions.md`.

## Everyday use

| Task | Command |
|---|---|
| Stop, the data stays | `docker compose stop` |
| Start again | `docker compose up -d` |
| Run the Spark jobs for one day | `docker compose exec scheduler bash scripts/run_spark_jobs.sh 2026-12-29` |
| Open the SQL console | `docker compose exec spark-master /opt/spark/bin/spark-sql` |
| Test the Spark jobs | `docker compose exec spark-master python3 -m pytest /project/spark/tests` |

**`docker compose down -v` deletes all collected data.** Without `-v` the data stays.

What runs on its own:

| When (UTC) | What |
|---|---|
| minutes 5, 25, 45 | GitHub events from two hours earlier and gaps from the last 24 hours |
| minute 55 | new partitions in the Hive tables |
| 03:00 | Spark jobs from `config/spark_jobs.txt` for the previous day |
| every 24 h and after a NiFi start | Hugging Face snapshot |

Logs are in `logs/<job>/<date>.log`.

## Web interfaces

| Service | Address |
|---|---|
| NiFi | http://localhost:8080/nifi |
| HDFS | http://localhost:9870 |
| Spark | http://localhost:8090 |
| Jupyter | http://localhost:8888/lab?token=bigdata |
| HBase | http://localhost:16010 |

They are available only on this computer. Do not publish the ports: most services have no login.

## Backup

Copies the raw data to the folder `raw_backup` next to the repository:

```bash
docker exec bigdata-namenode /opt/hadoop/bin/hdfs dfs -get /warehouse/raw.db /tmp/raw_backup
docker cp bigdata-namenode:/tmp/raw_backup ../raw_backup
docker exec bigdata-namenode rm -r /tmp/raw_backup
```

Restore to empty tables:

```bash
docker cp ../raw_backup bigdata-namenode:/tmp/raw_backup
docker exec bigdata-namenode /opt/hadoop/bin/hdfs dfs -put -f /tmp/raw_backup/gh_events /tmp/raw_backup/hf_snapshots /warehouse/raw.db/
docker exec bigdata-namenode rm -r /tmp/raw_backup
docker compose exec scheduler bash scripts/console/hive_partitions.sh
```
