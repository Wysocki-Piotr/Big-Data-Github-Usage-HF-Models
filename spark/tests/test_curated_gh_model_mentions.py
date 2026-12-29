from datetime import datetime

import pytest

MODEL_SCHEMA = ("model_id string, model_name_norm string, families array<string>, base_model string, "
                "downloads_30d long, downloads_all_time long")
EVENT_SCHEMA = ("event_id string, event_type string, created_at string, repo_id string, repo_name string, "
                "actor_login string, action string, ref string, is_default_branch boolean, text_title string, "
                "text_body string, issue_body string, issue_number long, matched_keywords array<string>, is_bot boolean")

MODELS = [
    # Both copies have more downloads than the original
    ("Qwen/Qwen3-8B", "qwen3-8b", ["qwen"], "Qwen/Qwen3-8B-Base", 50, 100),
    ("someone/Qwen3-8B-GGUF", "qwen3-8b", ["qwen"], None, 90, 5000),
    ("mirror/Qwen3_8B", "qwen3-8b", ["qwen"], "Qwen/Qwen3-8B", 90, 6000),
    # Only copies
    ("someone/Llama-3.2-1B-GGUF", "llama-3.2-1b", ["llama"], None, 10, 10),
    ("meta-llama/Llama-3.2-1B-FP8", "llama-3.2-1b", ["llama"], None, 5, 20),
    # Two originals; the first one has more downloads since publication
    ("example-org/new-thing-1b", "new-thing-1b", [], None, 10, 30),
    ("other-org/new-thing-1b", "new-thing-1b", [], None, 20, 20),
    # Too ambiguous: no digit, too short
    ("example-org/ACE-Step", "ace-step", ["ace_step"], None, 10, 10),
    ("example-org/abc-1", "abc-1", [], None, 10, 10),
]


def issue(event_id: str, title: str | None, keywords: list[str], body: str | None = None) -> tuple:
    return (event_id, "IssuesEvent", "2026-04-18T12:10:41Z", "1", "example-org/server", "example-user", "opened",
            None, None, title, body, None, 7, keywords, False)


@pytest.fixture(scope="module")
def models(spark):
    from curated_gh_model_mentions import named_models

    return named_models(spark.createDataFrame(MODELS, MODEL_SCHEMA))


@pytest.fixture(scope="module")
def mentions(spark, models):
    from curated_gh_model_mentions import transform

    events = [
        issue("exact", "Out of memory with Qwen3-8B-GGUF", ["gguf", "qwen"], body="Qwen3_8B. crashes, qwen3-8b too"),
        issue("family", "qwen is slow", ["qwen"]),
        issue("several", "Qwen3-8B or meta-llama/Llama-3.2-1B, or gemma?", ["gemma", "llama", "qwen"]),
        issue("format", "Cannot open a GGUF file", ["gguf"]),
        issue("no_family", "https://huggingface.co/example-org/new-thing-1b does not load", ["hf_link"]),
        issue("longer_name", "Qwen3-8B-Instruct-v9 fails", ["qwen"]),
    ]
    rows = transform(spark.createDataFrame(events, EVENT_SCHEMA), models).collect()
    result = {}
    for row in rows:
        result.setdefault(row.event_id, []).append(row)
    return result


def pairs(rows: list) -> set[tuple]:
    assert len(rows) == len({(row.family, row.model_id) for row in rows}), "repeated rows"
    return {(row.family, row.model_id) for row in rows}


def test_one_model_is_used_for_a_name(models):
    assert {row["name"]: row.model_id for row in models.collect()} == {
        "qwen3-8b": "Qwen/Qwen3-8B",
        "llama-3.2-1b": "meta-llama/Llama-3.2-1B-FP8",
        "new-thing-1b": "example-org/new-thing-1b",
    }


def test_exact_model_in_different_spellings_gives_one_row(mentions):
    assert pairs(mentions["exact"]) == {("qwen", "Qwen/Qwen3-8B")}
    row = mentions["exact"][0]
    assert row.weight_formats == ["gguf"]
    assert row.issue_number == 7
    assert row.created_at == datetime(2026, 4, 18, 12, 10, 41)


def test_only_family(mentions):
    assert pairs(mentions["family"]) == {("qwen", None)}


def test_several_models_and_a_family(mentions):
    assert pairs(mentions["several"]) == {
        ("qwen", "Qwen/Qwen3-8B"), ("llama", "meta-llama/Llama-3.2-1B-FP8"), ("gemma", None),
    }


def test_event_without_family_stays(mentions):
    assert pairs(mentions["format"]) == {(None, None)}
    assert mentions["format"][0].weight_formats == ["gguf"]


def test_model_outside_the_dictionary(mentions):
    assert pairs(mentions["no_family"]) == {(None, "example-org/new-thing-1b")}
    assert mentions["no_family"][0].weight_formats == []


def test_part_of_a_longer_name_is_not_the_model(mentions):
    assert pairs(mentions["longer_name"]) == {("qwen", None)}
