# Functional tests

Every test has the same form: goal, steps, expected result, confirmation. Screenshots and logs go to `docs/testy/`.
Commands are run in the main folder of the repository.

**Status of part A:** the tests below are written, but none of them has been run yet.

## Part A: ingest and infrastructure

### A1. Start from zero (integration stage 9)
- **Goal:** the whole environment starts on a clean computer with the README only.
- **Steps:** follow "Start from zero" in `README.md`, then run `docker compose ps -a`.
- **Expected:** all services are `healthy` or `running`; `init` and `hbase-init` ended with code 0; the NiFi UI shows three groups without invalid processors.
- **Confirmation:** _to be added_

### A2. Setup can be repeated
- **Goal:** running the setup again does not change or break anything.
- **Steps:** `docker compose up -d init hbase-init`, then `docker compose logs --tail 40 init hbase-init`.
- **Expected:** both end with code 0, the logs say that the flow and the HBase tables already exist.
- **Confirmation:** _to be added_

### A3. GitHub download
- **Goal:** the hourly file is downloaded once and complete.
- **Steps:** `docker compose exec scheduler python3 scripts/gh_archive.py hourly`, then the same command again.
- **Expected:** the first run downloads the missing hours, the second one downloads nothing new; the hours are in `data/state/gh_done.txt`; there are no `.part` files in `inbox/gh`.
- **Confirmation:** _to be added_

### A4. Filter and transformation in NiFi
- **Goal:** the NiFi filter gives the same result as the analysis in `notebooks/EDA.ipynb`.
- **Steps:** `docker compose exec scheduler python3 scripts/gh_archive.py backfill --from 2026-04-18 --to 2026-04-18`, then open the row `2026-04-18-15` in `logs/nifi/gh_filter_stats.csv`.
- **Expected:** `all_events` = 158425, as in the notebook. `keyword_hits` is close to 256 but not equal, because the notebook also counted `WatchEvent` and `ForkEvent` and did not have the keywords `nvfp4` and `onnx`.
- **Confirmation:** _to be added_

### A5. Messages on Kafka (integration stage 1)
- **Goal:** GitHub records match the contract.
- **Steps:** `docker compose exec scheduler python3 scripts/check_kafka.py gh-events-filtered --count 1000`, then `bash scripts/console/kafka_topics.sh peek ingest-dlq`.
- **Expected:** 0 invalid messages, no messages on `ingest-dlq`.
- **Confirmation:** _to be added_

### A6. Hugging Face snapshot (integration stage 2)
- **Goal:** the daily snapshot is complete.
- **Steps:** after the first start wait until the group *Hugging Face to Kafka* has empty queues, then run `docker compose exec scheduler python3 scripts/check_kafka.py hf-models-snapshots --count 5000`.
- **Expected:** 0 invalid messages; the topic has 10,000 top models plus the models modified in the last 24 hours; `errors/hf` is empty.
- **Confirmation:** _to be added_

### A7. Writing to HDFS and Hive (integration stage 3)
- **Goal:** no record is lost or repeated between Kafka and Hive.
- **Steps:** wait until `bash scripts/console/kafka_lag.sh` shows LAG 0, wait 6 more minutes, run `bash scripts/console/check_ingest.sh`.
- **Expected:** the number of rows equals the number of unique IDs in both tables. For GitHub, rows = messages minus the duplicates found by the processor *GH: remove duplicates*.
- **Confirmation:** _to be added_

### A8. Deduplication
- **Goal:** the same hour sent twice gives no repeated rows.
- **Steps:** delete one hour from `data/state/gh_done.txt`, run the backfill for that day, repeat test A7.
- **Expected:** more messages on Kafka, the same number of rows in `raw.gh_events`.
- **Confirmation:** _to be added_

### A9. Failure of Kafka
- **Goal:** a break in Kafka does not lose data.
- **Steps:** `docker compose stop kafka`, download one new hour, wait 2 minutes, `docker compose start kafka`, wait up to 10 minutes for the next attempt, repeat test A7.
- **Expected:** NiFi keeps the records in the queue and sends them after the restart; `errors/` stays empty.
- **Confirmation:** _to be added_

### A10. Backfill (integration stage 5)
- **Goal:** all three months are loaded.
- **Steps:** run the backfill from `README.md`. After it ends, compare the hours in `data/state/gh_done.txt` and `logs/missing_hours.csv` with `SELECT count(DISTINCT event_date) FROM raw.gh_events WHERE event_date BETWEEN '2026-03-01' AND '2026-05-31'`.
- **Expected:** downloaded + missing hours from this period = 2208, 92 days in the table.
- **Confirmation:** _to be added_

### A11. HBase tables and random reads (integration stage 7)
- **Goal:** results can be read by row key.
- **Steps:** `docker compose exec scheduler python3 scripts/hbase_read.py tables`; after the Spark jobs also `hbase_read.py random <table>` for each table.
- **Expected:** five tables; every read returns the same values as the row in `analytics.*`.
- **Confirmation:** _to be added_

### A12. Schedule (integration stage 8)
- **Goal:** a full day passes without manual work.
- **Steps:** leave the environment running for 24 hours, then check `logs/gh_hourly/`, `logs/hive_partitions/`, `logs/spark_daily/` and `errors/`.
- **Expected:** 24 new hours in `data/state/gh_done.txt` or `logs/missing_hours.csv`, one new `snapshot_date`, all jobs ended with code 0.
- **Confirmation:** _to be added_
