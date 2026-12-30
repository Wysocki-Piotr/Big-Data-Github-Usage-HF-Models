from datetime import date, timedelta

import pytest

MENTION_SCHEMA = ("event_id string, event_type string, repo_id string, is_default_branch boolean, is_bot boolean, "
                  "family string, event_date string")

DAYS = [str(date(2026, 3, 1) + timedelta(days=n)) for n in range(29)]
HISTORY, TODAY = DAYS[:28], DAYS[28]


def created(family: str, day: str, number: int, event_type: str = "CreateEvent", is_default_branch: bool | None = True,
            is_bot: bool = False) -> list[tuple]:
    "Events of one family on one day, two in every repository."
    return [(f"{family}-{day}-{event_type}-{is_default_branch}-{is_bot}-{n}", event_type, str(n // 2),
             is_default_branch, is_bot, family, day) for n in range(number)]


def test_days_with_history():
    from analytics_anomalies import days_with_history

    assert days_with_history(DAYS, set(DAYS)) == [TODAY]
    assert days_with_history([TODAY], set(DAYS) - {"2026-03-10"}) == []
    assert days_with_history([TODAY], set(HISTORY)) == []


def test_anomalies(spark):
    from analytics_anomalies import find_anomalies

    rows = []
    for number, day in enumerate(HISTORY):
        rows += created("qwen", day, 10)
        rows += created("gemma", day, 8 if number % 2 else 12)
    rows += created("qwen", TODAY, 20) + created("qwen", TODAY, 10, is_default_branch=False)
    rows += created("qwen", TODAY, 20)  # the same events again: several models of one family
    rows += created("gemma", TODAY, 16)  # z-score 2.9
    rows += created("glm", TODAY, 6)  # nothing before, so the days without events count as 0
    rows += created("kimi", TODAY, 4)  # fewer than 5
    # Not counted: bots, tags and other events
    rows += created("yolo", TODAY, 50, is_bot=True) + created("yolo", TODAY, 50, is_default_branch=None)
    rows += created("yolo", TODAY, 50, event_type="PushEvent", is_default_branch=None)

    found = find_anomalies(spark.createDataFrame(rows, MENTION_SCHEMA)).where(f"event_date = '{TODAY}'").collect()
    assert {r.family: (r.created, r.repositories, r.usual_mean, r.usual_std, r.z_score) for r in found} == {
        "qwen": (30, 10, 10.0, 1.0, pytest.approx(20.0)),
        "glm": (6, 3, 0.0, 1.0, pytest.approx(6.0)),
    }
