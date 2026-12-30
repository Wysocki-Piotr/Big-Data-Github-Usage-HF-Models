"""Builds analytics.anomalies: days on which a family had many more new branches and repositories than usual.

    spark-submit /project/spark/jobs/analytics_anomalies.py --date 2026-04-18
    spark-submit /project/spark/jobs/analytics_anomalies.py --from 2026-03-01 --to 2026-05-31

Every day is compared with the 28 days before it. Days without this full history are skipped.
Events of bots are left out. Running it again replaces only the chosen days.
"""
from datetime import date, timedelta

from common import days_from_arguments, replace_partition, require_tables
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

HISTORY_DAYS = 28
MIN_Z_SCORE = 3
MIN_CREATED = 5

CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS analytics.anomalies (
  family       STRING,
  created      BIGINT COMMENT 'new branches and repositories on this day',
  repositories BIGINT COMMENT 'different repositories in which they were created',
  usual_mean   DOUBLE COMMENT 'mean of created in the 28 days before',
  usual_std    DOUBLE COMMENT 'standard deviation of created in the 28 days before, at least 1',
  z_score      DOUBLE COMMENT '(created - usual_mean) / usual_std'
)
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
"""


def days_before(day: str, number: int) -> str:
    return str(date.fromisoformat(day) - timedelta(days=number))


def days_with_history(days: list[str], available: set[str]) -> list[str]:
    "Those of the days that have data, also from each of the 28 days before."
    return [day for day in days if all(days_before(day, n) in available for n in range(HISTORY_DAYS + 1))]


def find_anomalies(mentions: DataFrame) -> DataFrame:
    """Compares every day with the 28 days before it.

    mentions: curated.gh_model_mentions. The result is correct only for the days from days_with_history.
    """
    created = (
        mentions
        # is_default_branch is null for tags
        .where((F.col("event_type") == "CreateEvent") & F.col("is_default_branch").isNotNull())
        .where(~F.col("is_bot") & F.col("family").isNotNull())
        .groupBy("family", "event_date")
        # An event with several models of one family has several rows
        .agg(F.countDistinct("event_id").alias("created"), F.countDistinct("repo_id").alias("repositories"))
    )
    # Days without new branches and repositories of a family have no rows, but they must lower the mean
    every_day = created.select("family").distinct().crossJoin(mentions.select("event_date").distinct())
    history = Window.partitionBy("family").orderBy("event_date").rowsBetween(-HISTORY_DAYS, -1)
    return (
        every_day.join(created, ["family", "event_date"], "left").fillna(0, ["created", "repositories"])
        .withColumn("usual_mean", F.avg("created").over(history))
        # Without the minimum a family that is always at 0 would divide by 0
        .withColumn("usual_std", F.greatest(F.stddev("created").over(history), F.lit(1.0)))
        .withColumn("z_score", (F.col("created") - F.col("usual_mean")) / F.col("usual_std"))
        .where((F.col("z_score") > MIN_Z_SCORE) & (F.col("created") >= MIN_CREATED))
        .select("event_date", "family", "created", "repositories", "usual_mean", "usual_std", "z_score")
    )


def main() -> None:
    days = days_from_arguments(__doc__)
    spark = SparkSession.builder.appName(f"analytics_anomalies {days[0]}").enableHiveSupport().getOrCreate()
    require_tables(spark, "curated.gh_model_mentions")
    spark.sql(CREATE_TABLE)

    mentions = spark.table("curated.gh_model_mentions").where(
        F.col("event_date").between(days_before(days[0], HISTORY_DAYS), days[-1]))
    available = {row.event_date for row in mentions.select("event_date").distinct().collect()}
    checked = days_with_history(days, available)
    if not checked:
        # Not an error: the daily run has no full history in the first weeks
        print(f"analytics.anomalies: no day with data from the {HISTORY_DAYS} days before it, nothing to do")
        return

    anomalies = find_anomalies(mentions).where(F.col("event_date").isin(checked)).cache()
    for day in checked:
        # A day without anomalies is saved too, so that old results do not stay after a repeated run
        replace_partition(anomalies.where(F.col("event_date") == day).drop("event_date"),
                          "analytics.anomalies", "event_date", day)

    anomalies.orderBy(F.desc("z_score"), "event_date", "family").select(
        "event_date", "family", "created", "repositories",
        *[F.round(name, 1).alias(name) for name in ("usual_mean", "usual_std", "z_score")],
    ).show(20, truncate=False)
    print(f"analytics.anomalies: {anomalies.count()} anomalies, {len(checked)} of {len(days)} days checked "
          f"({checked[0]} - {checked[-1]}), the others have no full history")


if __name__ == "__main__":
    main()
