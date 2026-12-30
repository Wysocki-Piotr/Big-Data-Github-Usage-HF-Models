"""Builds analytics.model_daily: how often a family or a model is mentioned on GitHub on each day.

    spark-submit /project/spark/jobs/analytics_model_daily.py --date 2026-04-18
    spark-submit /project/spark/jobs/analytics_model_daily.py --from 2026-03-01 --to 2026-05-31

Events can be added up over days, repositories cannot: the same one can appear on many days.
Running it again replaces only the chosen days.
"""
from common import days_from_arguments, replace_partition, require_tables
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS analytics.model_daily (
  level               STRING COMMENT 'family or model',
  name                STRING COMMENT 'name of the family or model_id',
  events              BIGINT COMMENT 'unique events with a mention',
  events_without_bots BIGINT COMMENT 'the same without events of bots',
  repositories        BIGINT COMMENT 'different repositories of these events, also with bots'
)
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
"""


def count_mentions(mentions: DataFrame) -> DataFrame:
    "mentions: curated.gh_model_mentions from one day."
    levels = F.explode(F.array(
        F.struct(F.lit("family").alias("level"), F.col("family").alias("name")),
        F.struct(F.lit("model").alias("level"), F.col("model_id").alias("name")),
    ))
    return (
        mentions.select("event_id", "repo_id", "is_bot", levels.alias("mention"))
        .where(F.col("mention.name").isNotNull())
        .groupBy("mention.level", "mention.name")
        .agg(
            # An event with several models of one family has several rows
            F.countDistinct("event_id").alias("events"),
            F.countDistinct(F.when(~F.col("is_bot"), F.col("event_id"))).alias("events_without_bots"),
            F.countDistinct("repo_id").alias("repositories"),
        )
    )


def main() -> None:
    days = days_from_arguments(__doc__)
    spark = SparkSession.builder.appName(f"analytics_model_daily {days[0]}").enableHiveSupport().getOrCreate()
    require_tables(spark, "curated.gh_model_mentions")
    spark.sql(CREATE_TABLE)

    saved = 0
    for day in days:
        mentions = spark.table("curated.gh_model_mentions").where(F.col("event_date") == day)
        if mentions.isEmpty():
            print(f"{day}: no data in curated.gh_model_mentions, skipped", flush=True)
            continue
        replace_partition(count_mentions(mentions), "analytics.model_daily", "event_date", day)
        saved += 1
        print(f"{day}: saved", flush=True)
    print(f"analytics.model_daily: {saved} of {len(days)} days saved")


if __name__ == "__main__":
    main()
