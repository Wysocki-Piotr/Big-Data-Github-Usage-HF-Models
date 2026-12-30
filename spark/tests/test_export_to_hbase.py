from datetime import datetime

import pytest
from pyspark.sql import Row

DAY = "2026-04-15"


class FakeTable:
    "Keeps rows in memory. Like in HBase, a write changes only the columns it contains."

    def __init__(self, rows: dict[bytes, dict[bytes, bytes]]):
        self.rows = rows

    def scan(self, filter=None):
        return iter([(key, {}) for key in sorted(self.rows)])

    def batch(self, batch_size=None):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *error):
        return None

    def put(self, key, columns):
        self.rows.setdefault(key, {}).update(columns)

    def delete(self, key):
        self.rows.pop(key, None)


@pytest.mark.parametrize(("table", "row", "key"), [
    ("model_daily", Row(level="family", name="qwen", event_date=DAY), "family:qwen#20260415"),
    ("model_daily", Row(level="model", name="Qwen/Qwen3-8B", event_date=DAY), "Qwen/Qwen3-8B#20260415"),
    ("model_issues", Row(level="family", name="qwen", category="oom", event_date=DAY), "family:qwen#oom#20260415"),
    ("format_issues", Row(weight_format="gguf", category="oom", event_date=DAY), "gguf#20260415"),
    ("anomalies", Row(family="qwen", event_date=DAY), "20260415#qwen"),
])
def test_keys(table, row, key):
    from export_to_hbase import day_of_key, make_key

    assert make_key(table, row) == key
    assert day_of_key(table, key) == "20260415"


def test_categories_of_a_format_are_columns():
    from export_to_hbase import make_rows

    rows = [
        Row(weight_format="gguf", category="oom", issues=3, issues_without_bots=2, all_issues=8, problem_share=0.375,
            event_date=DAY),
        Row(weight_format="gguf", category="all", issues=4, issues_without_bots=3, all_issues=8, problem_share=0.5,
            event_date=DAY),
    ]
    assert make_rows("format_issues", rows) == {"gguf#20260415": {
        "issues": "4", "issues_without_bots": "3", "all_issues": "8", "problem_share": "0.5", "issues_oom": "3"}}


def test_empty_values_are_left_out():
    from export_to_hbase import make_rows

    period = "2026-03-01_2026-03-31"
    day = datetime(2026, 3, 1, 12)
    rows = [
        Row(model_id="org/used-7b", published_at=day, days_to_first_mention=0, repositories=2, period=period),
        Row(model_id="org/unused-7b", published_at=day, days_to_first_mention=None, repositories=0, period=period),
    ]
    assert make_rows("model_adoption", rows) == {
        "org/used-7b": {"published_at": "2026-03-01 12:00:00", "days_to_first_mention": "0", "repositories": "2",
                        "period": period},
        "org/unused-7b": {"published_at": "2026-03-01 12:00:00", "repositories": "0", "period": period},
    }


def test_only_exported_days_are_replaced():
    from export_to_hbase import day_of_key, replace_rows

    table = FakeTable({
        b"gguf#20260414": {b"d:issues": b"1"},
        b"gguf#20260415": {b"d:issues": b"9", b"d:issues_oom": b"9"},  # issues_oom is no longer in Hive
        b"onnx#20260415": {b"d:issues": b"9"},  # the whole row is no longer in Hive
    })
    for _ in range(2):  # a repeated export gives the same result
        found = replace_rows(table, {"gguf#20260415": {"issues": "4"}},
                             lambda key: day_of_key("format_issues", key) == "20260415")
        assert found == 1
        assert table.rows == {b"gguf#20260414": {b"d:issues": b"1"}, b"gguf#20260415": {b"d:issues": b"4"}}
