"""Shared by the Spark jobs: the keyword dictionary and the rules for model names."""
from pathlib import Path

import yaml
from pyspark.sql import Column
from pyspark.sql import functions as F

CONFIG = Path(__file__).resolve().parents[2] / "config"

# Endings that describe a variant of the weights, not another model
VARIANT_SUFFIX = (
    r"(?:-(?:gguf|safetensors|onnx|mlx|gptq|awq|bnb|nf4|nvfp4|mxfp4|fp8|fp16|bf16|int[48]|\d(?:\.\d)?-?bit))+$"
)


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
