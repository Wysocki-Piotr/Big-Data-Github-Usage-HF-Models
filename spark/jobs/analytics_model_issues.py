"""Builds analytics.model_issues: how many problem issues mention a family or a model on each day.

    spark-submit /project/spark/jobs/analytics_model_issues.py --date 2026-04-18
    spark-submit /project/spark/jobs/analytics_model_issues.py --from 2026-03-01 --to 2026-05-31

Do not add up the days: an issue discussed on five days would count five times. For a period use
analytics_model_issue_ranking.py. Do not add up the categories either, use the category "all".
Running it again replaces only the chosen days.
"""
from common import days_from_arguments, replace_partition, require_tables
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS analytics.model_issues (
  level               STRING COMMENT 'family or model',
  name                STRING COMMENT 'name of the family or model_id',
  category            STRING COMMENT 'category of the problem, or all',
  issues              BIGINT COMMENT 'unique issues',
  issues_without_bots BIGINT COMMENT 'unique issues in which a person mentioned the model'
)
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
"""


def count_issues(mentions: DataFrame, problems: DataFrame) -> DataFrame:
    """Counts unique problem issues for each family and model.

    mentions: curated.gh_model_mentions, problems: curated.gh_issue_problems, both from the same day or period.
    """
    issue = ["repo_name", "issue_number"]
    levels = F.explode(F.array(
        F.struct(F.lit("family").alias("level"), F.col("family").alias("name")),
        F.struct(F.lit("model").alias("level"), F.col("model_id").alias("name")),
    ))
    # One row for each issue and each family or model mentioned in it
    named = (
        mentions.where(F.col("issue_number").isNotNull())
        .select(*issue, "is_bot", levels.alias("mention"))
        .where(F.col("mention.name").isNotNull())
        .groupBy(*issue, "mention.level", "mention.name")
        .agg(F.max((~F.col("is_bot")).cast("int")).alias("by_person"))
    )
    # An issue can have several categories, so "all" is needed to count it once
    categories = problems.select(*issue, F.explode(F.array("category", F.lit("all"))).alias("category")).distinct()
    return (
        named.join(categories, issue)
        .groupBy("level", "name", "category")
        .agg(F.count("*").alias("issues"), F.sum("by_person").alias("issues_without_bots"))
    )


def main() -> None:
    days = days_from_arguments(__doc__)
    spark = SparkSession.builder.appName(f"analytics_model_issues {days[0]}").enableHiveSupport().getOrCreate()
    require_tables(spark, "curated.gh_model_mentions", "curated.gh_issue_problems")
    spark.sql(CREATE_TABLE)

    saved = 0
    for day in days:
        mentions = spark.table("curated.gh_model_mentions").where(F.col("event_date") == day)
        problems = spark.table("curated.gh_issue_problems").where(F.col("event_date") == day)
        if mentions.isEmpty() or problems.isEmpty():
            print(f"{day}: no data in curated.gh_model_mentions or curated.gh_issue_problems, skipped", flush=True)
            continue
        replace_partition(count_issues(mentions, problems), "analytics.model_issues", "event_date", day)
        saved += 1
        print(f"{day}: saved", flush=True)
    print(f"analytics.model_issues: {saved} of {len(days)} days saved")


if __name__ == "__main__":
    main()
