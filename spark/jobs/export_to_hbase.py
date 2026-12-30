"""Copies the results from analytics.* in Hive to HBase, where one result can be read by its key without Spark.

    spark-submit /project/spark/jobs/export_to_hbase.py --date 2026-04-18
    spark-submit /project/spark/jobs/export_to_hbase.py --from 2026-03-01 --to 2026-05-31

    HBase table      key                                         example
    model_daily      name#yyyyMMdd                               family:qwen#20260415
    model_issues     name#category#yyyyMMdd                      Qwen/Qwen3-8B#oom#20260415
    format_issues    weight_format#yyyyMMdd                      gguf#20260415
    anomalies        yyyyMMdd#family                             20260415#qwen
    model_adoption   model_id                                    Qwen/Qwen3-8B

The name of a family has the prefix "family:", the name of an exact model is its model_id.
The daily tables are copied for the chosen days. model_adoption is copied only when it was calculated for exactly
the same period. Running it again replaces the copied results. Days without results in Hive stay unchanged.
"""
import time
from collections.abc import Callable, Iterable
from contextlib import closing

import happybase
from common import days_from_arguments, require_tables
from pyspark.sql import Row, SparkSession
from pyspark.sql import functions as F
from thriftpy2.transport import TTransportException

HBASE_HOST = "hbase-thrift"
BATCH_SIZE = 1000

DAILY_TABLES = ["model_daily", "model_issues", "format_issues", "anomalies"]

HBaseRows = dict[str, dict[str, str]]  # key -> column -> value


def make_key(table: str, row: Row) -> str:
    if table == "model_adoption":
        return row.model_id
    day = row.event_date.replace("-", "")
    if table == "anomalies":
        return f"{day}#{row.family}"
    if table == "format_issues":
        return f"{row.weight_format}#{day}"
    name = f"family:{row.name}" if row.level == "family" else row.name
    return f"{name}#{row.category}#{day}" if table == "model_issues" else f"{name}#{day}"


def day_of_key(table: str, key: str) -> str:
    "The part yyyyMMdd of a key from one of the daily tables."
    return key.split("#")[0 if table == "anomalies" else -1]


def make_rows(table: str, rows: Iterable[Row]) -> HBaseRows:
    "Turns Hive rows into HBase rows. Values are text, empty values are left out."
    in_key = {"level", "name", "category", "weight_format", "family", "model_id", "event_date"}
    result: HBaseRows = {}
    for row in rows:
        columns = {name: str(value) for name, value in row.asDict().items() if name not in in_key and value is not None}
        if table == "format_issues" and row.category != "all":
            # The key has no category, so every category is a column: issues_oom, issues_performance
            columns = {f"issues_{row.category}": columns["issues"]}
        result.setdefault(make_key(table, row), {}).update(columns)
    return result


def saved_keys(target: happybase.Table, is_replaced: Callable[[str], bool]) -> list[str]:
    "Keys in HBase that belong to the exported results."
    keys = (key.decode() for key, _ in target.scan(filter="KeyOnlyFilter()"))
    return [key for key in keys if is_replaced(key)]


def replace_rows(target: happybase.Table, rows: HBaseRows, is_replaced: Callable[[str], bool]) -> int:
    "Replaces the exported results in one HBase table. Returns the number of rows after the change."
    # A write changes only the columns it contains, so old rows are deleted first
    with target.batch(batch_size=BATCH_SIZE) as batch:
        for key in saved_keys(target, is_replaced):
            batch.delete(key.encode())
    time.sleep(0.1)  # a delete also hides rows written in the same millisecond
    with target.batch(batch_size=BATCH_SIZE) as batch:
        for key, columns in rows.items():
            batch.put(key.encode(), {f"d:{name}".encode(): value.encode() for name, value in columns.items()})
    return len(saved_keys(target, is_replaced))


def connect() -> happybase.Connection:
    try:
        return happybase.Connection(HBASE_HOST, 9090, timeout=60_000)
    except TTransportException as error:
        raise SystemExit(f"HBase does not answer, start it with: docker compose up -d ({error})") from error


def export(table: str, rows: HBaseRows, is_replaced: Callable[[str], bool]) -> bool:
    "Saves one table and compares the number of rows. Returns False when it is different."
    # A new connection for each table: HBase closes a connection that waits for Spark too long
    with closing(connect()) as connection:
        found = replace_rows(connection.table(f"bigdata:{table}"), rows, is_replaced)
    print(f"{table}: {len(rows)} rows from Hive, {found} in HBase", flush=True)
    return found == len(rows)


def partitions(spark: SparkSession, table: str) -> set[str]:
    "Values of the partition column, also of partitions without rows."
    return {row.partition.split("=", 1)[1] for row in spark.sql(f"SHOW PARTITIONS analytics.{table}").collect()}


def main() -> None:
    days = days_from_arguments(__doc__)
    period = f"{days[0]}_{days[-1]}"
    connect().close()  # stops at once when HBase is not running
    spark = SparkSession.builder.appName(f"export_to_hbase {period}").enableHiveSupport().getOrCreate()
    require_tables(spark, *[f"analytics.{table}" for table in DAILY_TABLES])

    different = []
    for table in DAILY_TABLES:
        ready = sorted(set(days) & partitions(spark, table))
        if not ready:
            print(f"{table}: no results in Hive for the chosen days, skipped", flush=True)
            continue
        rows = make_rows(table, spark.table(f"analytics.{table}").where(F.col("event_date").isin(ready)).collect())
        replaced_days = {day.replace("-", "") for day in ready}
        if not export(table, rows, lambda key: day_of_key(table, key) in replaced_days):
            different.append(table)
        print(f"  {len(ready)} of {len(days)} days have results", flush=True)

    if spark.catalog.tableExists("analytics.model_adoption") and period in partitions(spark, "model_adoption"):
        adoption = spark.table("analytics.model_adoption").where(F.col("period") == period).collect()
        # The key has no period, so the table keeps the results of one period
        if not export("model_adoption", make_rows("model_adoption", adoption), lambda key: True):
            different.append("model_adoption")
    else:
        print(f"model_adoption: no results in Hive for the period {period}, skipped", flush=True)

    if different:
        raise SystemExit(f"Different number of rows in Hive and HBase: {', '.join(different)}")
    print("export_to_hbase: finished")


if __name__ == "__main__":
    main()
