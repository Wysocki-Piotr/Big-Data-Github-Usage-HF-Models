"""Builds curated.gh_issue_problems: technical problems reported in GitHub issues.

    spark-submit /project/spark/jobs/curated_gh_issue_problems.py --date 2026-04-18
    spark-submit /project/spark/jobs/curated_gh_issue_problems.py --from 2026-03-01 --to 2026-05-31

One row is one category of one issue that had an event on that day. Issues without a problem are left out.
The rules are in config/issue_categories.yaml. Running it again replaces only the chosen days.
"""
from common import days_from_arguments, load_patterns, matching_names, replace_partition
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS curated.gh_issue_problems (
  repo_name    STRING,
  issue_number BIGINT,
  category     STRING
)
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
"""


def problem_categories(text: Column) -> Column:
    "Categories of the problem described in the text, or an empty list when it is not a problem."
    def found(section: str) -> Column:
        return matching_names(text, load_patterns(section, "issue_categories.yaml"))

    categories, topics = found("categories"), found("topics")
    is_problem = (F.size(categories) > 0) | (F.size(found("problem_words")) > 0)
    named = F.concat(categories, topics)
    return (
        F.when(is_problem & (F.size(named) > 0), named)
        .when(is_problem, F.array(F.lit("other")))
        .otherwise(F.array().cast("array<string>"))
    )


def transform(events: DataFrame) -> DataFrame:
    "Classifies the issues found in raw.gh_events rows of one day."
    # Every comment also carries the title and the description of its issue. The newest event has the current text
    newest_first = Window.partitionBy("repo_name", "issue_number").orderBy(F.desc("created_at"), F.desc("event_id"))
    description = F.when(F.col("event_type") == "IssueCommentEvent", F.col("issue_body")).otherwise(F.col("text_body"))
    return (
        events
        .where(F.col("issue_number").isNotNull())  # null for pull requests and comments on them
        .withColumn("position", F.row_number().over(newest_first))
        .where(F.col("position") == 1)
        .select("repo_name", "issue_number", F.concat_ws("\n", "text_title", description).alias("text"))
        .select("repo_name", "issue_number", F.explode(problem_categories(F.col("text"))).alias("category"))
    )


def main() -> None:
    days = days_from_arguments(__doc__)
    spark = SparkSession.builder.appName(f"curated_gh_issue_problems {days[0]}").enableHiveSupport().getOrCreate()
    spark.sql(CREATE_TABLE)

    saved = 0
    for day in days:
        events = spark.table("raw.gh_events").where(F.col("event_date") == day)
        if events.isEmpty():
            print(f"{day}: no events, skipped", flush=True)
            continue
        replace_partition(transform(events), "curated.gh_issue_problems", "event_date", day)
        saved += 1

        issue = F.struct("repo_name", "issue_number")
        issues = events.where(F.col("issue_number").isNotNull()).agg(F.countDistinct(issue)).first()[0]
        problems = spark.table("curated.gh_issue_problems").where(F.col("event_date") == day).agg(
            F.countDistinct(issue).alias("all"),
            F.countDistinct(F.when(F.col("category") == "other", issue)).alias("other"),
        ).first()
        print(f"{day}: {problems['all']} of {issues} issues are problems, {problems['other']} of them without "
              f"a known category", flush=True)
    print(f"curated.gh_issue_problems: {saved} of {len(days)} days saved")


if __name__ == "__main__":
    main()
