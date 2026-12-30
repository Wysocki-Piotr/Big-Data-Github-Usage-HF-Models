MENTION_SCHEMA = "event_id string, repo_id string, is_bot boolean, family string, model_id string"


def test_every_event_counts_once(spark):
    from analytics_model_daily import count_mentions

    mentions = [
        # One event with two models of one family
        ("1", "10", False, "qwen", "Qwen/Qwen3-8B"), ("1", "10", False, "qwen", "Qwen/Qwen3-4B"),
        # The same repository, then a bot in another one
        ("2", "10", False, "qwen", None), ("3", "20", True, "qwen", "Qwen/Qwen3-8B"),
        # Only a weight format; a model without a known family
        ("4", "30", False, None, None), ("5", "30", False, None, "org/new-7b"),
    ]
    found = {
        (r.level, r.name): (r.events, r.events_without_bots, r.repositories)
        for r in count_mentions(spark.createDataFrame(mentions, MENTION_SCHEMA)).collect()
    }
    assert found == {
        ("family", "qwen"): (3, 2, 2),
        ("model", "Qwen/Qwen3-8B"): (2, 1, 2),
        ("model", "Qwen/Qwen3-4B"): (1, 1, 1),
        ("model", "org/new-7b"): (1, 1, 1),
    }
