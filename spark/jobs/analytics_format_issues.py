"""Builds analytics.format_issues: how many problem issues mention a weight format on each day.

    spark-submit /project/spark/jobs/analytics_format_issues.py --date 2026-04-18
    spark-submit /project/spark/jobs/analytics_format_issues.py --from 2026-03-01 --to 2026-05-31

Do not add up the days: an issue discussed on five days would count five times. For a period use
analytics_format_issue_ranking.py. Do not add up the categories either, use the category "all".
Running it again replaces only the chosen days.
"""
from common import days_from_arguments, replace_partition, require_tables
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# The other formats from model_families.yaml are too rare to compare
FORMATS = ["gguf", "safetensors", "fp8", "nvfp4", "onnx"]

CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS analytics.format_issues (
  weight_format       STRING,
  category            STRING COMMENT 'category of the problem, or all',
  issues              BIGINT COMMENT 'unique problem issues',
  issues_without_bots BIGINT COMMENT 'unique problem issues in which a person mentioned the format',
  all_issues          BIGINT COMMENT 'unique issues with this format, also those without a problem',
  problem_share       DOUBLE COMMENT 'issues / all_issues'
)
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
"""


def count_format_issues(mentions: DataFrame, problems: DataFrame) -> DataFrame:
    """Counts unique problem issues for each weight format, and their share in all issues with this format.

    mentions: curated.gh_model_mentions, problems: curated.gh_issue_problems, both from the same day or period.
    """
    issue = ["repo_name", "issue_number"]
    # One row for each issue and each format mentioned in it
    named = (
        mentions.where(F.col("issue_number").isNotNull())
        .select(*issue, "is_bot", F.explode("weight_formats").alias("weight_format"))
        .where(F.col("weight_format").isin(FORMATS))
        .groupBy(*issue, "weight_format")
        .agg(F.max((~F.col("is_bot")).cast("int")).alias("by_person"))
    )
    all_issues = named.groupBy("weight_format").agg(F.count("*").alias("all_issues"))
    # An issue can have several categories, so "all" is needed to count it once
    categories = problems.select(*issue, F.explode(F.array("category", F.lit("all"))).alias("category")).distinct()
    counts = (
        named.join(categories, issue)
        .groupBy("weight_format", "category")
        .agg(F.count("*").alias("issues"), F.sum("by_person").alias("issues_without_bots"))
    )
    # A format without any problem stays in the results with 0 issues in the category "all"
    return (
        all_issues.join(counts, "weight_format", "left")
        .fillna({"category": "all", "issues": 0, "issues_without_bots": 0})
        .withColumn("problem_share", F.col("issues") / F.col("all_issues"))
        .select("weight_format", "category", "issues", "issues_without_bots", "all_issues", "problem_share")
    )


def main() -> None:
    days = days_from_arguments(__doc__)
    spark = SparkSession.builder.appName(f"analytics_format_issues {days[0]}").enableHiveSupport().getOrCreate()
    require_tables(spark, "curated.gh_model_mentions", "curated.gh_issue_problems")
    spark.sql(CREATE_TABLE)

    saved = 0
    for day in days:
        mentions = spark.table("curated.gh_model_mentions").where(F.col("event_date") == day)
        problems = spark.table("curated.gh_issue_problems").where(F.col("event_date") == day)
        if mentions.isEmpty() or problems.isEmpty():
            print(f"{day}: no data in curated.gh_model_mentions or curated.gh_issue_problems, skipped", flush=True)
            continue
        replace_partition(count_format_issues(mentions, problems), "analytics.format_issues", "event_date", day)
        saved += 1
        print(f"{day}: saved", flush=True)
    print(f"analytics.format_issues: {saved} of {len(days)} days saved")


if __name__ == "__main__":
    main()
