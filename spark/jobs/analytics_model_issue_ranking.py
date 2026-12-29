"""Builds analytics.model_issue_ranking: families and models with the most problem issues in a period.

    spark-submit /project/spark/jobs/analytics_model_issue_ranking.py --from 2026-03-01 --to 2026-05-31

Every issue counts once in the whole period. Families are ordered by the number of issues. Models are ordered
by issues per day of availability in the period, and only models with at least 10 problem issues are included.
It is started by hand, not every day. Running it again replaces only the results of the same period.
"""
from analytics_model_issues import count_issues
from common import days_from_arguments, replace_partition, require_tables
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

MIN_MODEL_ISSUES = 10

CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS analytics.model_issue_ranking (
  level               STRING COMMENT 'family or model',
  name                STRING COMMENT 'name of the family or model_id',
  category            STRING COMMENT 'category of the problem, or all',
  position            INT    COMMENT 'place in the ranking of its level and category',
  issues              BIGINT COMMENT 'unique issues',
  issues_without_bots BIGINT COMMENT 'unique issues in which a person mentioned the model',
  available_days      INT    COMMENT 'only models: days from publication, within the period',
  issues_per_day      DOUBLE COMMENT 'only models: issues / available_days'
)
PARTITIONED BY (period STRING)
STORED AS PARQUET
"""


def rank(counts: DataFrame, published: DataFrame, first: str, last: str) -> DataFrame:
    "counts: result of count_issues for the whole period; published: model_id, created_at."
    first_day = F.greatest(F.lit(first).cast("date"), F.to_date("created_at"))
    enough = (
        counts.where((F.col("level") == "model") & (F.col("category") == "all") & (F.col("issues") >= MIN_MODEL_ISSUES))
        .select("name")
    )
    models = (
        counts.where(F.col("level") == "model").join(enough, "name")
        .join(published.withColumnRenamed("model_id", "name"), "name")
        .withColumn("available_days", F.datediff(F.lit(last).cast("date"), first_day) + 1)
        .where(F.col("available_days") > 0)  # published after the period
        .withColumn("issues_per_day", F.col("issues") / F.col("available_days"))
        .drop("created_at")
    )
    families = (
        counts.where(F.col("level") == "family")
        .withColumn("available_days", F.lit(None).cast("int"))
        .withColumn("issues_per_day", F.lit(None).cast("double"))
    )
    # issues_per_day is null for families, so they are ordered by issues
    order = Window.partitionBy("level", "category").orderBy(F.desc("issues_per_day"), F.desc("issues"), "name")
    return (
        families.unionByName(models)
        .withColumn("position", F.row_number().over(order))
        .select("level", "name", "category", "position", "issues", "issues_without_bots", "available_days",
                "issues_per_day")
    )


def main() -> None:
    days = days_from_arguments(__doc__)
    first, last = days[0], days[-1]
    period = f"{first}_{last}"
    spark = SparkSession.builder.appName(f"analytics_model_issue_ranking {period}").enableHiveSupport().getOrCreate()
    require_tables(spark, "curated.hf_models", "curated.gh_model_mentions", "curated.gh_issue_problems")
    spark.sql(CREATE_TABLE)

    in_period = F.col("event_date").between(first, last)
    mentions = spark.table("curated.gh_model_mentions").where(in_period)
    problems = spark.table("curated.gh_issue_problems").where(in_period)
    for name, table in (("curated.gh_model_mentions", mentions), ("curated.gh_issue_problems", problems)):
        found = table.select("event_date").distinct().count()
        if found == 0:
            raise SystemExit(f"{name} has no data from {first} to {last}")
        if found < len(days):
            print(f"WARNING: {name} has only {found} of {len(days)} days, the ranking is not complete")

    published = spark.table("curated.hf_models").groupBy("model_id").agg(F.min("created_at").alias("created_at"))
    ranking = rank(count_issues(mentions, problems), published, first, last)
    replace_partition(ranking, "analytics.model_issue_ranking", "period", period)

    top = (
        spark.table("analytics.model_issue_ranking")
        .where((F.col("period") == period) & (F.col("category") == "all") & (F.col("position") <= 10))
        .orderBy("level", "position")
        .select("level", "position", "name", "issues", "issues_without_bots", "available_days",
                F.round("issues_per_day", 2).alias("issues_per_day"))
    )
    top.show(20, truncate=False)
    print(f"analytics.model_issue_ranking: period {period} saved")


if __name__ == "__main__":
    main()
