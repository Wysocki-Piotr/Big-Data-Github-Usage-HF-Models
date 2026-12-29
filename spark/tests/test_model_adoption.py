from datetime import datetime

MODEL_SCHEMA = ("model_id string, model_name_norm string, families array<string>, base_model string, "
                "created_at timestamp, downloads_30d long, downloads_all_time long")
PUBLISHED_SCHEMA = "model_id string, published_at timestamp"
MENTION_SCHEMA = ("model_id string, created_at timestamp, event_type string, repo_id string, repo_name string, "
                  "is_bot boolean")


def at(text: str) -> datetime:
    return datetime.fromisoformat(text)


def test_published_models(spark):
    from analytics_model_adoption import published_models

    snapshot = spark.createDataFrame([
        ("org/first-7b", "first-7b", [], None, at("2026-03-01T00:00:00"), 10, 10),
        ("org/last-7b", "last-7b", [], None, at("2026-05-02T23:59:59"), 10, 10),
        ("org/early-7b", "early-7b", [], None, at("2026-02-28T23:59:59"), 10, 10),
        ("org/late-7b", "late-7b", [], None, at("2026-05-03T00:00:00"), 10, 10),
        # Cannot be found by name: a copy and a name without a digit
        ("copy/first-7b-GGUF", "first-7b", [], "org/first-7b", at("2026-03-05T00:00:00"), 90, 90),
        ("org/some-model", "some-model", [], None, at("2026-03-05T00:00:00"), 10, 10),
    ], MODEL_SCHEMA)
    rows = published_models(snapshot, "2026-03-01", "2026-05-02").collect()
    assert {row.model_id for row in rows} == {"org/first-7b", "org/last-7b"}


def test_first_mentions(spark):
    from analytics_model_adoption import first_mentions

    models = spark.createDataFrame([
        ("org/used-7b", at("2026-04-01T12:00:00")),
        ("org/same-day-7b", at("2026-04-01T12:00:00")),
        ("org/last-day-7b", at("2026-04-01T12:00:00")),
        ("org/unused-7b", at("2026-04-01T12:00:00")),
    ], PUBLISHED_SCHEMA)
    mentions = spark.createDataFrame([
        # Before publication, by a bot, then three mentions in two repositories
        ("org/used-7b", at("2026-04-01T11:00:00"), "PushEvent", "1", "a/early", False),
        ("org/used-7b", at("2026-04-02T10:00:00"), "PushEvent", "2", "a/bot", True),
        ("org/used-7b", at("2026-04-05T10:00:00"), "IssuesEvent", "4", "a/second", False),
        ("org/used-7b", at("2026-04-04T09:00:00"), "CreateEvent", "3", "a/first", False),
        ("org/used-7b", at("2026-04-06T10:00:00"), "PushEvent", "3", "a/first", False),
        ("org/same-day-7b", at("2026-04-01T13:00:00"), "PushEvent", "1", "a/b", False),
        ("org/last-day-7b", at("2026-04-30T23:00:00"), "PushEvent", "1", "a/b", False),
        # Too late, and an event without an exact model
        ("org/unused-7b", at("2026-05-01T00:00:00"), "PushEvent", "1", "a/b", False),
        (None, at("2026-04-05T10:00:00"), "PushEvent", "1", "a/b", False),
    ], MENTION_SCHEMA)
    found = {
        row.model_id: (row.days_to_first_mention, row.first_event_type, row.first_repo_name, row.repositories)
        for row in first_mentions(models, mentions).collect()
    }
    assert found == {
        "org/used-7b": (3, "CreateEvent", "a/first", 2),
        "org/same-day-7b": (0, "PushEvent", "a/b", 1),
        "org/last-day-7b": (29, "PushEvent", "a/b", 1),
        "org/unused-7b": (None, None, None, 0),
    }
