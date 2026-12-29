"""Builds analytics.model_adoption: how many days passed from the publication of a model to its first mention on GitHub.

    spark-submit /project/spark/jobs/analytics_model_adoption.py --from 2026-03-01 --to 2026-05-31

The dates are the period of the GitHub data. Every model is observed for 30 days, the day of publication included,
so only models published at least 30 days before the end of the period are used. Events of bots are left out.
It is started by hand, not every day. Running it again replaces only the results of the same period.

Run curated_gh_model_mentions.py for the whole period first, with the same Hugging Face snapshot. A model that is
only in a newer snapshot would look like a model without mentions.
"""
from common import days_from_arguments, read_period, replace_partition, require_tables
from curated_gh_model_mentions import named_models
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

OBSERVED_DAYS = 30

CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS analytics.model_adoption (
  model_id              STRING,
  published_at          TIMESTAMP,
  days_to_first_mention INT       COMMENT 'calendar days, 0 is the day of publication, null without a mention',
  first_mention_at      TIMESTAMP,
  first_event_type      STRING    COMMENT 'type of the GitHub event with the first mention',
  first_repo_name       STRING    COMMENT 'repository with the first mention',
  repositories          BIGINT    COMMENT 'different repositories that mentioned the model in the observed days'
)
PARTITIONED BY (period STRING)
STORED AS PARQUET
"""


def published_models(snapshot: DataFrame, first: str, last: str) -> DataFrame:
    """Models published from the day first to the day last: model_id, published_at.

    Only models that curated_gh_model_mentions.py can find by name: the others would always be without a mention.
    """
    return (
        snapshot.join(named_models(snapshot).select("model_id"), "model_id", "left_semi")
        .where(F.to_date("created_at").between(first, last))
        .select("model_id", F.col("created_at").alias("published_at"))
    )


def first_mentions(models: DataFrame, mentions: DataFrame) -> DataFrame:
    "models: result of published_models; mentions: curated.gh_model_mentions from the whole period."
    days_after = F.datediff("created_at", "published_at")
    found = (
        mentions.where(~F.col("is_bot"))
        .join(F.broadcast(models), "model_id")
        .where((F.col("created_at") >= F.col("published_at")) & (days_after < OBSERVED_DAYS))
        .groupBy("model_id")
        .agg(
            # The smallest struct is the one with the earliest created_at
            F.min(F.struct("created_at", "event_type", "repo_name")).alias("first"),
            F.countDistinct("repo_id").alias("repositories"),
        )
    )
    # Models without a mention stay in the results
    return (
        models.join(found, "model_id", "left")
        .select(
            "model_id",
            "published_at",
            F.datediff("first.created_at", "published_at").alias("days_to_first_mention"),
            F.col("first.created_at").alias("first_mention_at"),
            F.col("first.event_type").alias("first_event_type"),
            F.col("first.repo_name").alias("first_repo_name"),
            F.coalesce("repositories", F.lit(0)).alias("repositories"),
        )
    )


def main() -> None:
    days = days_from_arguments(__doc__)
    if len(days) < OBSERVED_DAYS:
        raise SystemExit(f"The period must have at least {OBSERVED_DAYS} days")
    first, last_published = days[0], days[-OBSERVED_DAYS]
    period = f"{first}_{days[-1]}"
    spark = SparkSession.builder.appName(f"analytics_model_adoption {period}").enableHiveSupport().getOrCreate()
    require_tables(spark, "curated.hf_models", "curated.gh_model_mentions")
    spark.sql(CREATE_TABLE)

    hf_models = spark.table("curated.hf_models")
    newest = hf_models.agg(F.max("snapshot_date")).first()[0]
    if newest is None:
        raise SystemExit("curated.hf_models is empty, run curated_hf_models.py first")
    models = published_models(hf_models.where(F.col("snapshot_date") == newest), first, last_published)
    mentions = read_period(spark, "curated.gh_model_mentions", days)
    replace_partition(first_mentions(models, mentions), "analytics.model_adoption", "period", period)

    saved = spark.table("analytics.model_adoption").where(F.col("period") == period)
    waited = F.col("days_to_first_mention")
    summary = saved.agg(
        F.count("*").alias("models"),
        F.count(waited).alias("mentioned"),
        F.count(F.when(waited == 0, 1)).alias("same_day"),
        F.count(F.when(waited < 7, 1)).alias("first_week"),
        F.expr("percentile(days_to_first_mention, 0.5)").alias("median"),
    ).first()
    (
        saved.where(F.col("repositories") > 0)
        .orderBy(F.desc("repositories"), "model_id").limit(20)
        .select("model_id", F.to_date("published_at").alias("published"), "days_to_first_mention", "repositories",
                "first_event_type", "first_repo_name")
        .show(truncate=False)
    )
    print(f"Models published from {first} to {last_published}: {summary['models']}, snapshot {newest}")
    print(f"Mentioned within {OBSERVED_DAYS} days: {summary['mentioned']}, on the day of publication: "
          f"{summary['same_day']}, in the first 7 days: {summary['first_week']}")
    print(f"Median days to the first mention, only mentioned models: {summary['median']}")
    print(f"analytics.model_adoption: period {period} saved")


if __name__ == "__main__":
    main()
