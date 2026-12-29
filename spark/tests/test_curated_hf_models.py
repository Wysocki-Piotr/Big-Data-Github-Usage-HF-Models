from datetime import datetime

import pytest

SCHEMA = ("model_id string, created_at string, tags array<string>, likes long, downloads_30d long, "
          "downloads_all_time long, ingested_at string, snapshot_date string")


def raw(model_id: str, tags: list[str], likes: int = 1, ingested_at: str = "2026-12-29T10:00:00Z") -> tuple:
    return model_id, "2026-04-02T09:30:00.000Z", tags, likes, 10, 100, ingested_at, "2026-12-29"


@pytest.fixture(scope="module")
def models(spark):
    from curated_hf_models import transform

    rows = [
        raw("example-org/Qwen3-8B-GGUF", ["gguf", "text-generation", "base_model:Qwen/Qwen3-8B",
                                          "base_model:quantized:Qwen/Qwen3-8B", "license:apache-2.0", "region:us"]),
        # Several formats, no license, no base model
        raw("example-org/all_MiniLM-L6-v2", ["sentence-transformers", "safetensors", "onnx"]),
        # The format is only in the name; the base model has another format
        raw("example-org/gemma-3-4b-it-FP8", ["base_model:quantized:example-org/gemma-3-4b-it-GGUF"]),
        # Not in the dictionary, no author, no tags
        raw("unknown-thing", []),
        # The same model twice in one day: the newer row stays
        raw("mlx-community/Llama-3.2-1B-4bit", ["mlx"], likes=1, ingested_at="2026-12-29T08:00:00Z"),
        raw("mlx-community/Llama-3.2-1B-4bit", ["mlx"], likes=2, ingested_at="2026-12-29T20:00:00Z"),
    ]
    return {row.model_id: row for row in transform(spark.createDataFrame(rows, SCHEMA)).collect()}


def test_gguf_model(models):
    row = models["example-org/Qwen3-8B-GGUF"]
    assert row.author == "example-org"
    assert row.model_name_norm == "qwen3-8b"
    assert row.families == ["qwen"]
    assert row.weight_formats == ["gguf"]
    assert row.license == "apache-2.0"
    assert row.base_model == "Qwen/Qwen3-8B"
    assert row.created_at == datetime(2026, 4, 2, 9, 30)


def test_several_formats_and_missing_tags(models):
    row = models["example-org/all_MiniLM-L6-v2"]
    assert row.model_name_norm == "all-minilm-l6-v2"
    assert row.weight_formats == ["onnx", "safetensors"]
    assert row.license is None
    assert row.base_model is None


def test_format_from_name_not_from_base_model(models):
    row = models["example-org/gemma-3-4b-it-FP8"]
    assert row.weight_formats == ["fp8"]
    assert row.model_name_norm == "gemma-3-4b-it"
    assert row.base_model == "example-org/gemma-3-4b-it-GGUF"


def test_unknown_model_stays_with_empty_lists(models):
    row = models["unknown-thing"]
    assert row.author is None
    assert row.families == []
    assert row.weight_formats == []


def test_one_row_per_model(models):
    assert len(models) == 5
    row = models["mlx-community/Llama-3.2-1B-4bit"]
    assert row.likes == 2
    assert row.weight_formats == ["mlx"]
    assert row.model_name_norm == "llama-3.2-1b"
