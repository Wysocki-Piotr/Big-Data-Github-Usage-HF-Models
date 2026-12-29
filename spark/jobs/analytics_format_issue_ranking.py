"""Builds analytics.format_issue_ranking: weight formats with the most problem issues in a period.

    spark-submit /project/spark/jobs/analytics_format_issue_ranking.py --from 2026-03-01 --to 2026-05-31

Every issue counts once in the whole period. Formats are ordered by the number of problem issues. A popular format
has more of them, so compare also problem_share: the part of all issues with this format that are problems.
It is started by hand, not every day. Running it again replaces only the results of the same period.
"""
from analytics_format_issues import count_format_issues
from common import days_from_arguments, read_period, replace_partition, require_tables
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS analytics.format_issue_ranking (
  weight_format       STRING,
  category            STRING COMMENT 'category of the problem, or all',
  position            INT    COMMENT 'place in the ranking of its category',
  issues              BIGINT COMMENT 'unique problem issues',
  issues_without_bots BIGINT COMMENT 'unique problem issues in which a person mentioned the format',
  all_issues          BIGINT COMMENT 'unique issues with this format, also those without a problem',
  problem_share       DOUBLE COMMENT 'issues / all_issues'
)
PARTITIONED BY (period STRING)
STORED AS PARQUET
"""


def rank_formats(counts: DataFrame) -> DataFrame:
    "counts: result of count_format_issues for the whole period."
    order = Window.partitionBy("category").orderBy(F.desc("issues"), "weight_format")
    return counts.withColumn("position", F.row_number().over(order)).select(
        "weight_format", "category", "position", "issues", "issues_without_bots", "all_issues", "problem_share")


def main() -> None:
    days = days_from_arguments(__doc__)
    period = f"{days[0]}_{days[-1]}"
    spark = SparkSession.builder.appName(f"analytics_format_issue_ranking {period}").enableHiveSupport().getOrCreate()
    require_tables(spark, "curated.gh_model_mentions", "curated.gh_issue_problems")
    spark.sql(CREATE_TABLE)

    mentions = read_period(spark, "curated.gh_model_mentions", days)
    problems = read_period(spark, "curated.gh_issue_problems", days)
    ranking = rank_formats(count_format_issues(mentions, problems))
    replace_partition(ranking, "analytics.format_issue_ranking", "period", period)

    (
        spark.table("analytics.format_issue_ranking")
        .where((F.col("period") == period) & (F.col("category") == "all"))
        .orderBy("position")
        .select("position", "weight_format", "issues", "issues_without_bots", "all_issues",
                F.round("problem_share", 3).alias("problem_share"))
        .show(truncate=False)
    )
    print(f"analytics.format_issue_ranking: period {period} saved")


if __name__ == "__main__":
    main()
