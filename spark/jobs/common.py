"""Shared by the Spark jobs: the days to calculate, the keyword dictionary and the rules for model names."""
import argparse
from datetime import date, timedelta
from pathlib import Path

import yaml
from pyspark.sql import Column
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


def load_patterns(section: str) -> dict[str, str]:
    "Reads one section of config/model_families.yaml: families, formats or links."
    with open(CONFIG / "model_families.yaml", encoding="utf-8") as file:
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
