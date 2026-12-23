-- Raw tables on top of the Parquet files written by NiFi. Safe to run again.
-- Times are ISO-8601 strings in UTC, exactly as in contracts/. Spark casts them to timestamps.
-- The databases curated and analytics are empty: their tables are created by the Spark jobs.

CREATE DATABASE IF NOT EXISTS raw LOCATION '/warehouse/raw.db';
CREATE DATABASE IF NOT EXISTS curated LOCATION '/warehouse/curated.db';
CREATE DATABASE IF NOT EXISTS analytics LOCATION '/warehouse/analytics.db';

CREATE EXTERNAL TABLE IF NOT EXISTS raw.gh_events (
  `event_id`          STRING,
  `created_at`        STRING,
  `repo_id`           STRING,
  `repo_name`         STRING,
  `actor_login`       STRING,
  `action`            STRING,
  `ref`               STRING,
  `is_default_branch` BOOLEAN,
  `text_title`        STRING,
  `text_body`         STRING,
  `issue_body`        STRING,
  `issue_number`      BIGINT,
  `labels`            ARRAY<STRING>,
  `matched_keywords`  ARRAY<STRING>,
  `is_bot`            BOOLEAN,
  `ingested_at`       STRING,
  `schema_version`    INT
)
PARTITIONED BY (`event_date` STRING, `event_type` STRING)
STORED AS PARQUET
LOCATION '/warehouse/raw.db/gh_events';

CREATE EXTERNAL TABLE IF NOT EXISTS raw.hf_snapshots (
  `model_id`           STRING,
  `created_at`         STRING,
  `tags`               ARRAY<STRING>,
  `likes`              BIGINT,
  `downloads_30d`      BIGINT,
  `downloads_all_time` BIGINT,
  `ingested_at`        STRING,
  `schema_version`     INT
)
PARTITIONED BY (`snapshot_date` STRING)
STORED AS PARQUET
LOCATION '/warehouse/raw.db/hf_snapshots';
