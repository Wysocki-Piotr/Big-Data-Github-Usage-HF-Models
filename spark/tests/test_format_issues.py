import pytest

MENTION_SCHEMA = "repo_name string, issue_number long, is_bot boolean, family string, weight_formats array<string>"
PROBLEM_SCHEMA = "repo_name string, issue_number long, category string"


@pytest.fixture(scope="module")
def counts(spark):
    from analytics_format_issues import count_format_issues

    mentions = [
        # One issue: two families in one event, then a bot, then a second format
        ("a/b", 1, False, "qwen", ["gguf"]), ("a/b", 1, False, "gemma", ["gguf"]), ("a/b", 1, True, "qwen", ["gguf"]),
        ("a/b", 1, False, "qwen", ["gguf", "onnx"]),
        # Only a bot; the same number in another repository
        ("a/b", 2, True, None, ["gguf"]), ("c/d", 1, False, "qwen", ["gguf"]),
        # Not problems
        ("a/b", 3, False, "qwen", ["gguf"]), ("a/b", 4, False, "flux", ["fp8"]),
        # A pull request; a format that is not compared; an event without a format
        ("a/b", None, False, "qwen", ["gguf"]), ("a/b", 1, False, "qwen", ["gptq"]), ("a/b", 1, False, "qwen", []),
    ]
    problems = [("a/b", 1, "oom"), ("a/b", 1, "performance"), ("a/b", 1, "oom"), ("a/b", 2, "oom"), ("c/d", 1, "other")]
    return count_format_issues(
        spark.createDataFrame(mentions, MENTION_SCHEMA), spark.createDataFrame(problems, PROBLEM_SCHEMA))


def test_every_issue_counts_once(counts):
    found = {
        (r.weight_format, r.category): (r.issues, r.issues_without_bots, r.all_issues, r.problem_share)
        for r in counts.collect()
    }
    assert found == {
        ("gguf", "all"): (3, 2, 4, 0.75),
        ("gguf", "oom"): (2, 1, 4, 0.5),
        ("gguf", "performance"): (1, 1, 4, 0.25),
        ("gguf", "other"): (1, 1, 4, 0.25),
        ("onnx", "all"): (1, 1, 1, 1.0),
        ("onnx", "oom"): (1, 1, 1, 1.0),
        ("onnx", "performance"): (1, 1, 1, 1.0),
        ("fp8", "all"): (0, 0, 1, 0.0),
    }


def test_ranking(counts):
    from analytics_format_issue_ranking import rank_formats

    found = {(r.category, r.position): r.weight_format for r in rank_formats(counts).collect()}
    assert found == {
        ("all", 1): "gguf", ("all", 2): "onnx", ("all", 3): "fp8",
        ("oom", 1): "gguf", ("oom", 2): "onnx",
        ("performance", 1): "gguf", ("performance", 2): "onnx",
        ("other", 1): "gguf",
    }


def test_formats_are_in_the_dictionary():
    from analytics_format_issues import FORMATS
    from common import load_patterns

    assert set(FORMATS) <= set(load_patterns("formats"))
