"""Shared by the Spark jobs: the days to calculate, saving to Hive, dictionaries and the rules for model names."""
import argparse
from datetime import date, timedelta
from pathlib import Path

import yaml
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

CONFIG = Path(__file__).resolve().parents[2] / "config"

# Endings that describe a variant of the weights, not another model
VARIANT_SUFFIX = (
    r"(?:-(?:gguf|safetensors|onnx|mlx|gptq|awq|bnb|nf4|nvfp4|mxfp4|fp8|fp16|bf16|int[48]|\d(?:\.\d)?-?bit))+$"
)


def days_from_arguments(description: str, arguments: list[str] | None = None) -> list[str]:
    "Days chosen with --date, or with --from and --to (both included)."
    parser = argparse.ArgumentParser(description=description, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--date", type=date.fromisoformat, help="one day, YYYY-MM-DD")
    parser.add_argument("--from", dest="first", type=date.fromisoformat, help="first day of a period")
    parser.add_argument("--to", dest="last", type=date.fromisoformat, help="last day of a period")
    args = parser.parse_args(arguments)
    if args.date and not args.first and not args.last:
        args.first = args.last = args.date
    elif args.date or not args.first or not args.last:
        parser.error("use --date, or --from together with --to")
    if args.first > args.last:
        parser.error("--from is later than --to")
    return [str(args.first + timedelta(days=n)) for n in range((args.last - args.first).days + 1)]


def require_tables(spark: SparkSession, *tables: str) -> None:
    "Stops the job with a clear message when an earlier job was not run yet."
    missing = [table for table in tables if not spark.catalog.tableExists(table)]
    if missing:
        raise SystemExit(f"Missing tables: {', '.join(missing)}. Run the jobs that build them first")


def read_period(spark: SparkSession, table: str, days: list[str]) -> DataFrame:
    "Rows of the table from the chosen days. Warns about missing days and stops the job when there are none."
    rows = spark.table(table).where(F.col("event_date").between(days[0], days[-1]))
    found = rows.select("event_date").distinct().count()
    if found == 0:
        raise SystemExit(f"{table} has no data from {days[0]} to {days[-1]}")
    if found < len(days):
        print(f"WARNING: {table} has only {found} of {len(days)} days, the results are not complete")
    return rows


def replace_partition(rows: DataFrame, table: str, column: str, value: str) -> None:
    "Saves the rows as one partition of the table. Other partitions stay unchanged."
    rows.coalesce(1).createOrReplaceTempView("new_rows")  # results are small, so one file is enough
    rows.sparkSession.sql(f"INSERT OVERWRITE TABLE {table} PARTITION ({column} = '{value}') "
                          f"SELECT {', '.join(rows.columns)} FROM new_rows")


def load_patterns(section: str, file_name: str = "model_families.yaml") -> dict[str, str]:
    "Reads one section of a dictionary from config/."
    with open(CONFIG / file_name, encoding="utf-8") as file:
        return yaml.safe_load(file)[section]


def matching_names(text: Column, patterns: dict[str, str]) -> Column:
    "Sorted names of the patterns found in the text. The rules are in the header of model_families.yaml."
    return F.array_compact(F.array(*[
        F.when(text.rlike(f"(?i)(?<![a-z0-9])(?:{pattern})(?![a-z])"), F.lit(name))
        for name, pattern in sorted(patterns.items())
    ]))


def normalised_name(model_id: Column) -> Column:
    "Qwen/Qwen3_8B-GGUF -> qwen3-8b"
    name = F.translate(F.lower(F.substring_index(model_id, "/", -1)), "_", "-")
    return F.regexp_replace(name, VARIANT_SUFFIX, "")


def possible_model_names(text: Column) -> Column:
    "All words of the text in the form of normalised_name: 'OOM with Qwen3_8B-GGUF.' -> [oom, with, qwen3-8b]"
    words = F.regexp_extract_all(F.translate(F.lower(text), "_", "-"), F.lit("[a-z0-9][a-z0-9.-]*[a-z0-9]"), F.lit(0))
    return F.array_distinct(F.transform(words, lambda word: F.regexp_replace(word, VARIANT_SUFFIX, "")))
