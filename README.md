# Big-Data-Github-Usage-HF-Models

How open models from Hugging Face are used on GitHub: a local Big Data pipeline from raw events to random reads of the results.

```
GH Archive ──(scripts/gh_archive.py, hourly)──► inbox/gh ─┐
                                                          ├─► NiFi ─► Kafka ─► NiFi ─► HDFS + Hive ─► Spark ─► HBase
Hugging Face API ─────────────(NiFi, daily)───────────────┘        (JSON)      (Parquet)   raw.*
```

| Step | Where |
|---|---|
| Hourly download, backfill | `scripts/gh_archive.py`, cron in `docker/scheduler/crontab` |
| Filtering, flattening, bot flag | NiFi group *GitHub to Kafka*, `nifi/scripts/filter_gh_events.groovy` |
| Daily model snapshot | NiFi group *Hugging Face to Kafka*, `nifi/scripts/flatten_hf_models.groovy` |
| Deduplication, JSON to Parquet, partitions | NiFi group *Kafka to HDFS* |
| Tables | `hive/create_tables.sql`, `scripts/console/hbase_create.hbase` |
| Message formats | `contracts/` |
| Rules agreed after the data analysis | `docs/data_analysis_conclusions.md` |

**Status:** data flows from both sources to the Hive tables `raw.*`. Spark jobs build `curated.hf_models` and `curated.gh_model_mentions`; `analytics.*` and the HBase tables are still empty. The tests are in `docs/testy.md`.

## Requirements

- Docker with Compose 2.20 or newer. On Windows and macOS: Docker Desktop.
- Memory for Docker: up to about 18 GB without HBase and 22 GB with HBase (sum of the limits in `docker-compose.yaml`; normal use is lower). On Windows set it with `memory=` in `%USERPROFILE%\.wslconfig`.
- About 20 GB of free disk space for images and data. The backfill downloads about 50 GB in total, but only a few files wait on the disk at a time.
- An x86-64 processor is recommended: the Hive image has no ARM version and is emulated there.

## Start from zero

1. Create the settings file. A Hugging Face token (`HF_TOKEN`) is optional: without it leave the line empty. Add the token before the first start, because it is used when the NiFi flow is built.

   ```bash
   cp .env.example .env
   ```

2. Build and start everything. The first start takes several minutes, mostly for downloading images. Four images are built locally: `bigdata/scheduler`, `bigdata/hive`, `bigdata/hbase` and `bigdata/spark`.

   ```bash
   docker compose up -d --build
   ```

3. Check that both setup containers finished: they should print `== Ready` and `HBase is ready`.

   ```bash
   docker compose logs init hbase-init
   ```

   Empty logs mean that the containers were not created: look for the error in the output of step 2 and run that command again.

   When a step fails, fix the cause and repeat it with `docker compose up -d init hbase-init`. Finished steps are skipped.

The hourly download and the daily snapshot now run on their own.

### Web interfaces

| Service | Address |
|---|---|
| NiFi | http://localhost:8080/nifi |
| HDFS | http://localhost:9870 |
| HBase | http://localhost:16010 |
| Spark | http://localhost:8090 |
| Jupyter | http://localhost:8888/lab?token=bigdata (`JUPYTER_TOKEN` in `.env`) |
| Hive (JDBC) | `jdbc:hive2://localhost:10000/` |
| Kafka (from the host) | `localhost:29092` |

Apart from the Jupyter token there are no logins, so all ports are open only on `127.0.0.1`. Do not publish them on the network. The scheduler container controls Docker through its socket.

### Backfill

Three months of GitHub data. It runs in the background and can be interrupted: the same command continues from the last hour.

```bash
docker compose exec -d scheduler bash scripts/cron_run.sh gh_backfill python3 scripts/gh_archive.py backfill --from 2026-03-01 --to 2026-05-31
```

Progress is in `logs/gh_backfill/`, hours that do not exist in GH Archive are in `logs/missing_hours.csv`.

## Schedule (UTC)

| When | What |
|---|---|
| minutes 5, 25, 45 | GH Archive file from two hours earlier. A file that is not published yet is tried 4 times, 20 minutes apart. Gaps from the last 24 hours are filled too |
| minute 55 | new partitions are added to the Hive tables |
| 03:00 | Spark jobs from `config/spark_jobs.txt` for the previous day |
| every 24 h and after a NiFi start | Hugging Face snapshot |

Spark jobs run in the container set by `SPARK_CONTAINER` in `.env`. It has this repository mounted at `/project`.

## Spark

Jobs and notebooks read the Hive tables directly, for example `spark.table("raw.gh_events")`. In Jupyter the `spark` session is ready to use. Settings are in `docker/spark/spark-defaults.conf`.

```bash
docker compose exec spark-master /opt/spark/bin/spark-sql -e "SELECT count(*) FROM raw.gh_events"
```

One job for one day, and the tests of all jobs:

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit /project/spark/jobs/curated_hf_models.py --date 2026-12-29
```

```bash
docker compose exec spark-master python3 -m pytest /project/spark/tests
```

The worker has 2 cores and 3 GB. An open notebook holds one core and 1 GB until its kernel is shut down, so a second notebook may wait for resources.

## Console scripts

They run on the host (Bash) or in the scheduler container: `docker compose exec scheduler bash <script>`.

| Script | What it does |
|---|---|
| `scripts/console/kafka_topics.sh create\|describe\|peek <topic>` | topics and example messages |
| `scripts/console/kafka_lag.sh` | messages not written to HDFS yet |
| `scripts/console/hdfs_ls.sh` | size and partitions of the raw data |
| `scripts/console/hive_partitions.sh` | registers new partitions |
| `scripts/console/check_ingest.sh` | compares Kafka messages with rows in Hive |
| `scripts/run_spark_jobs.sh [date] [--force]` | Spark jobs for one day |

Python scripts run in the scheduler container, for example:

```bash
docker compose exec scheduler python3 scripts/check_kafka.py gh-events-filtered
```

```bash
docker compose exec scheduler python3 scripts/hbase_read.py random model_daily
```

HBase shell examples for the presentation:

```bash
docker exec -it bigdata-hbase-master hbase shell /console/hbase_demo.hbase
```

## NiFi flow

The flow is described in code (`nifi/build_flow.py`) and built through the NiFi API. The build also saves it to `nifi/export/` as a flow definition (JSON) and a NiFi template (XML); commit both files.

- After a change in `build_flow.py`, build the flow again. This deletes the data waiting in the NiFi queues, so first check that they are empty.

  ```bash
  docker compose exec scheduler python3 nifi/build_flow.py --replace
  ```

- After a change made in the NiFi UI, save it with `--export-only`.
- Changes in `config/` need no rebuild: the files are read again for every GitHub file. After a change in `nifi/scripts/`, stop and start the processor that uses the script.

NiFi is 1.28 and not 2.x on purpose: it includes `PutHDFS` and the Parquet writer, and it still exports templates.

## When something goes wrong

- **Files in `errors/`:** the reason is in `docker compose logs nifi`. `errors/gh` can hold original `.json.gz` files, which can go back to `inbox/gh`, and already processed records, which cannot.
- **Messages on `ingest-dlq`:** records that do not match the schema, see `kafka_topics.sh peek ingest-dlq`.
- **An hour is missing in the data:** delete its line from `data/state/gh_done.txt` and run the backfill for that day.
- **Loading the same data again after deleting it from HDFS:** NiFi remembers the event IDs and would drop them as duplicates. Remove the NiFi container and its state volume first (`docker compose rm -sf nifi`, then `docker volume rm bigdata_nifi-state`).
- **The computer has too little memory:** set `COMPOSE_PROFILES=` in `.env` to start without HBase, or lower `NIFI_HEAP`.
- **Start again from an empty environment:** `docker compose down -v` deletes **all** collected data. Then also delete `data/state/`, or the hours downloaded before will be skipped.

## Snapshots without NiFi

`python3 scripts/hf_snapshot.py` saves the current snapshot to `data/hf_snapshots/` and needs only Python 3.10 or newer. Use it to collect data before the pipeline is running; Hugging Face does not publish past values. Later, `python3 scripts/hf_snapshot.py --load` sends the saved files to NiFi.
