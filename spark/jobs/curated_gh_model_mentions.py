"""Builds curated.gh_model_mentions: GitHub events joined with Hugging Face models.

    spark-submit /project/spark/jobs/curated_gh_model_mentions.py --date 2026-04-18
    spark-submit /project/spark/jobs/curated_gh_model_mentions.py --from 2026-03-01 --to 2026-05-31

One row is one event and one family or model found in it, so an event can have several rows:
count distinct events or issues, not rows. Every event has at least one row. model_id is null when
only the family is known; family is null too when only a weight format or a link was found.
Running it again replaces only the partitions of the chosen days.
"""
from common import VARIANT_SUFFIX, days_from_arguments, load_patterns, normalised_name, possible_model_names
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

# The snapshot also has thousands of recently modified models that nobody uses; their names would add false matches
TOP_MODELS = 10_000

SEARCHED_FIELDS = ["repo_name", "ref", "text_title", "text_body", "issue_body"]

CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS curated.gh_model_mentions (
  event_id          STRING,
  event_type        STRING,
  created_at        TIMESTAMP,
  repo_id           STRING,
  repo_name         STRING,
  actor_login       STRING,
  action            STRING,
  issue_number      BIGINT,
  is_default_branch BOOLEAN,
  is_bot            BOOLEAN,
  family            STRING,
  model_id          STRING COMMENT 'only when the full model name is in the text',
  weight_formats    ARRAY<STRING> COMMENT 'formats mentioned anywhere in the event'
)
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
"""


def named_models(snapshot: DataFrame) -> DataFrame:
    "One model for each name that can be searched in a text: name, model_id, families."
    name = F.col("model_name_norm")
    # A copy has a weight format at the end of its name, or its base model has the same name
    has_format = F.translate(F.lower("model_id"), "_", "-").rlike(VARIANT_SUFFIX)
    same_as_base = F.coalesce(normalised_name(F.col("base_model")) == name, F.lit(False))
    # Of the models with the same name an original is used before copies, then the most downloaded one
    best = F.max_by(
        F.struct("model_id", "families"),
        F.struct((~has_format & ~same_as_base).alias("is_original"), "downloads_all_time", "model_id"),
    )
    return (
        snapshot.orderBy(F.desc("downloads_30d"), "model_id").limit(TOP_MODELS)
        # Short names and names without a digit are too ambiguous
        .where((F.length(name) >= 6) & name.contains("-") & name.rlike("[0-9]"))
        .groupBy(name.alias("name")).agg(best.alias("best"))
        .select("name", "best.model_id", "best.families")
    )


def keywords_from(section: str) -> Column:
    "Those of matched_keywords that belong to one section of model_families.yaml."
    return F.array_intersect("matched_keywords", F.array(*[F.lit(name) for name in load_patterns(section)]))


def transform(events: DataFrame, models: DataFrame) -> DataFrame:
    "Joins raw.gh_events rows of one day with the result of named_models."
    words = events.select("event_id", F.explode(possible_model_names(F.concat_ws(" ", *SEARCHED_FIELDS))).alias("name"))
    exact = (
        words.join(F.broadcast(models), "name")
        .select("event_id", F.explode_outer("families").alias("family"), "model_id")
        .distinct()
    )
    # Families from the NiFi filter for which no exact model was found
    only_family = (
        events.select("event_id", F.explode(keywords_from("families")).alias("family"))
        .join(exact.select("event_id", "family"), ["event_id", "family"], "left_anti")
        .withColumn("model_id", F.lit(None).cast("string"))
    )
    return (
        events.select(
            "event_id", "event_type", F.to_timestamp("created_at").alias("created_at"), "repo_id", "repo_name",
            "actor_login", "action", "issue_number", "is_default_branch", "is_bot",
            keywords_from("formats").alias("weight_formats"),
        )
        .join(exact.unionByName(only_family), "event_id", "left")
        .select(
            "event_id", "event_type", "created_at", "repo_id", "repo_name", "actor_login", "action", "issue_number",
            "is_default_branch", "is_bot", "family", "model_id", "weight_formats",
        )
    )


def save_day(spark: SparkSession, day: str, models: DataFrame) -> bool:
    "Replaces the partition of one day. Returns False when there are no events from that day."
    events = spark.table("raw.gh_events").where(F.col("event_date") == day)
    if events.isEmpty():
        print(f"{day}: no events, skipped", flush=True)
        return False

    mentions = transform(events, models).coalesce(1)  # one day is small, so one file is enough
    mentions.createOrReplaceTempView("mentions")
    spark.sql(f"INSERT OVERWRITE TABLE curated.gh_model_mentions PARTITION (event_date = '{day}') "
              f"SELECT {', '.join(mentions.columns)} FROM mentions")

    saved = spark.table("curated.gh_model_mentions").where(F.col("event_date") == day).agg(
        F.count("*").alias("rows"),
        F.countDistinct("event_id").alias("events"),
        F.countDistinct(F.when(F.col("model_id").isNotNull(), F.col("event_id"))).alias("exact"),
        F.countDistinct("model_id").alias("models"),
    ).first()
    print(f"{day}: {saved['events']} of {events.count()} events in {saved['rows']} rows; "
          f"{saved['exact']} events name an exact model, {saved['models']} different models", flush=True)
    return True


def main() -> None:
    days = days_from_arguments(__doc__)

    spark = SparkSession.builder.appName(f"curated_gh_model_mentions {days[0]}").enableHiveSupport().getOrCreate()
    if not spark.catalog.tableExists("curated.hf_models"):
        raise SystemExit("curated.hf_models does not exist, run curated_hf_models.py first")

    # Hugging Face has no past snapshots, so events of every day are joined with the newest one
    hf_models = spark.table("curated.hf_models")
    newest = hf_models.agg(F.max("snapshot_date")).first()[0]
    if newest is None:
        raise SystemExit("curated.hf_models is empty, run curated_hf_models.py first")
    models = named_models(hf_models.where(F.col("snapshot_date") == newest)).cache()

    spark.sql(CREATE_TABLE)
    saved = sum(save_day(spark, day, models) for day in days)
    print(f"curated.gh_model_mentions: {saved} of {len(days)} days saved, models from the snapshot {newest}")


if __name__ == "__main__":
    main()
