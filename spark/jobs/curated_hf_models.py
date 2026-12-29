"""Builds one day of curated.hf_models from raw.hf_snapshots: one row per model.

    spark-submit /project/spark/jobs/curated_hf_models.py --date 2026-12-29

Running it again replaces only the partition of that day.
"""
import argparse
from datetime import date

from common import load_patterns, matching_names, normalised_name
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

# Tags that are not found by the patterns in model_families.yaml
FORMAT_TAGS = {"mlx": "mlx", "bitsandbytes": "bnb"}

CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS curated.hf_models (
  model_id           STRING,
  author             STRING,
  model_name_norm    STRING COMMENT 'lower case, without the author and the weight format',
  families           ARRAY<STRING>,
  weight_formats     ARRAY<STRING>,
  license            STRING,
  base_model         STRING,
  created_at         TIMESTAMP,
  likes              BIGINT,
  downloads_30d      BIGINT,
  downloads_all_time BIGINT
)
PARTITIONED BY (snapshot_date STRING)
STORED AS PARQUET
"""


def tag_value(prefix: str) -> Column:
    "Text after the prefix in the first tag that has it, or null."
    first = F.get(F.filter("tags", lambda tag: tag.startswith(prefix)), 0)
    return first.substr(F.lit(len(prefix) + 1), F.length(first))


def weight_formats() -> Column:
    # Tags with ":" are skipped: "base_model:org/Model-GGUF" says nothing about the format of this model
    simple_tags = F.filter("tags", lambda tag: ~tag.contains(":"))
    text = F.concat_ws(" ", F.col("model_id"), simple_tags)
    from_tags = F.array_compact(F.array(*[
        F.when(F.array_contains("tags", tag), F.lit(name)) for tag, name in FORMAT_TAGS.items()
    ]))
    return F.array_sort(F.array_union(matching_names(text, load_patterns("formats")), from_tags))


def base_model() -> Column:
    # "base_model:org/Model" can also be written as "base_model:quantized:org/Model"
    return F.regexp_replace(tag_value("base_model:"), "^(?:quantized|finetune|adapter|merge):", "")


def transform(snapshot: DataFrame) -> DataFrame:
    "Turns raw.hf_snapshots rows of one day into the columns of curated.hf_models."
    newest_first = Window.partitionBy("model_id").orderBy(F.desc("ingested_at"))
    return (
        snapshot
        .withColumn("position", F.row_number().over(newest_first))
        .where(F.col("position") == 1)
        .select(
            "model_id",
            F.when(F.col("model_id").contains("/"), F.substring_index("model_id", "/", 1)).alias("author"),
            normalised_name(F.col("model_id")).alias("model_name_norm"),
            matching_names(F.col("model_id"), load_patterns("families")).alias("families"),
            weight_formats().alias("weight_formats"),
            tag_value("license:").alias("license"),
            base_model().alias("base_model"),
            F.to_timestamp("created_at").alias("created_at"),
            "likes",
            "downloads_30d",
            "downloads_all_time",
        )
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--date", type=date.fromisoformat, required=True, help="snapshot date, YYYY-MM-DD")
    day = parser.parse_args().date.isoformat()

    spark = SparkSession.builder.appName(f"curated_hf_models {day}").enableHiveSupport().getOrCreate()
    snapshot = spark.table("raw.hf_snapshots").where(F.col("snapshot_date") == day)
    if snapshot.isEmpty():
        # Not an error: the computer could be off on that day, and the next jobs can use an older snapshot
        print(f"curated.hf_models: no snapshot from {day}, nothing to do")
        return

    spark.sql(CREATE_TABLE)
    models = transform(snapshot).coalesce(1)  # one day is small, so one file is enough
    models.createOrReplaceTempView("models")
    spark.sql(f"INSERT OVERWRITE TABLE curated.hf_models PARTITION (snapshot_date = '{day}') "
              f"SELECT {', '.join(models.columns)} FROM models")

    saved = spark.table("curated.hf_models").where(F.col("snapshot_date") == day)
    with_family = saved.where(F.size("families") > 0).count()
    print(f"curated.hf_models: {saved.count()} models from {day}, {with_family} with a known family")


if __name__ == "__main__":
    main()
