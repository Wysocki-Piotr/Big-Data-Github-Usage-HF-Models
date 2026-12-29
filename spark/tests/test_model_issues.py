import pytest

EVENT_SCHEMA = ("event_id string, event_type string, created_at string, repo_name string, issue_number long, "
                "text_title string, text_body string, issue_body string")
MENTION_SCHEMA = "repo_name string, issue_number long, is_bot boolean, family string, model_id string"
PROBLEM_SCHEMA = "repo_name string, issue_number long, category string"

QWEN = "Qwen/Qwen3-8B"


@pytest.mark.parametrize(("text", "expected"), [
    ("CUDA out of memory with Qwen3-8B", {"oom"}),
    ("torch.OutOfMemoryError when loading", {"oom"}),
    ("Generation is very slow on M3", {"performance"}),
    ("ModuleNotFoundError: No module named 'vllm'", {"installation"}),
    ("pip install fails on Windows", {"installation"}),
    ("Broken after the latest update", {"version_incompatibility"}),
    ("Error while loading the GGUF: failed to read the weights", {"weight_format"}),
    ("Quantized model returns gibberish", {"quantization"}),
    ("OOM and slow inference", {"oom", "performance"}),
    ("Qwen crashes on start", {"other"}),
    ("RuntimeError in generate()", {"other"}),
    ("Please add support for Qwen", set()),
    ("Please publish a quantized version", set()),
    ("Add a new room for the bloom model", set()),  # "oom" inside other words
])
def test_categories(spark, text, expected):
    from curated_gh_issue_problems import problem_categories
    from pyspark.sql import functions as F

    row = spark.createDataFrame([(text,)], "text string").select(problem_categories(F.col("text")).alias("found"))
    assert set(row.first().found) == expected


def test_issue_text_without_comments_and_pull_requests(spark):
    from curated_gh_issue_problems import transform

    events = [
        # The comment has an error, the issue does not
        ("1", "IssueCommentEvent", "2026-04-18T10:00:00Z", "a/b", 1, "Add Qwen", "I got an error", "Please add it"),
        # The description was edited between the two events
        ("2", "IssuesEvent", "2026-04-18T10:00:00Z", "a/b", 2, "Qwen", "It is slow", None),
        ("3", "IssueCommentEvent", "2026-04-18T11:00:00Z", "a/b", 2, "Qwen", "me too", "It is out of memory"),
        # A comment on a pull request
        ("4", "IssueCommentEvent", "2026-04-18T10:00:00Z", "a/b", None, "Fix crash", "ok", "Fixes an error"),
    ]
    rows = transform(spark.createDataFrame(events, EVENT_SCHEMA)).collect()
    assert [tuple(row) for row in rows] == [("a/b", 2, "oom")]


@pytest.fixture(scope="module")
def counts(spark):
    from analytics_model_issues import count_issues

    mentions = [
        # Three events of one issue, one of them by a bot
        ("a/b", 1, False, "qwen", QWEN), ("a/b", 1, False, "qwen", QWEN), ("a/b", 1, True, "qwen", QWEN),
        # Only a bot
        ("a/b", 2, True, "qwen", None),
        # The same number in another repository, two families
        ("c/d", 1, False, "qwen", None), ("c/d", 1, False, "gemma", None),
        # Not a problem; a pull request; an event without a family
        ("a/b", 3, False, "qwen", None), ("a/b", None, False, "qwen", None), ("a/b", 1, False, None, None),
    ]
    problems = [("a/b", 1, "oom"), ("a/b", 1, "performance"), ("a/b", 1, "oom"), ("a/b", 2, "oom"), ("c/d", 1, "other")]
    return count_issues(spark.createDataFrame(mentions, MENTION_SCHEMA), spark.createDataFrame(problems, PROBLEM_SCHEMA))


def test_every_issue_counts_once(counts):
    found = {(r.level, r.name, r.category): (r.issues, r.issues_without_bots) for r in counts.collect()}
    assert found == {
        ("family", "qwen", "all"): (3, 2),
        ("family", "qwen", "oom"): (2, 1),
        ("family", "qwen", "performance"): (1, 1),
        ("family", "qwen", "other"): (1, 1),
        ("family", "gemma", "all"): (1, 1),
        ("family", "gemma", "other"): (1, 1),
        ("model", QWEN, "all"): (1, 1),
        ("model", QWEN, "oom"): (1, 1),
        ("model", QWEN, "performance"): (1, 1),
    }


def test_ranking(spark):
    from analytics_model_issue_ranking import rank

    counts = spark.createDataFrame([
        ("family", "qwen", "all", 50, 40), ("family", "gemma", "all", 70, 60),
        ("model", "org/old-7b", "all", 31, 31), ("model", "org/old-7b", "oom", 4, 4),
        ("model", "org/new-7b", "all", 15, 15),
        ("model", "org/rare-7b", "all", 9, 9),  # fewer than 10 issues
        ("model", "org/future-7b", "all", 20, 20),  # published after the period
    ], "level string, name string, category string, issues long, issues_without_bots long")
    published = spark.createDataFrame([
        ("org/old-7b", "2025-01-01"), ("org/new-7b", "2026-05-22"), ("org/rare-7b", "2025-01-01"),
        ("org/future-7b", "2026-07-01"),
    ], "model_id string, created_at string").selectExpr("model_id", "to_timestamp(created_at) AS created_at")

    rows = rank(counts, published, "2026-05-01", "2026-05-31").collect()
    assert {(r.name, r.category): (r.position, r.available_days, r.issues_per_day) for r in rows} == {
        ("gemma", "all"): (1, None, None),
        ("qwen", "all"): (2, None, None),
        ("org/new-7b", "all"): (1, 10, 1.5),
        ("org/old-7b", "all"): (2, 31, 1.0),
        ("org/old-7b", "oom"): (1, 31, 4 / 31),
    }
