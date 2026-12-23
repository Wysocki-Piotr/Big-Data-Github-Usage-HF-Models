#!/usr/bin/env python3
"""Reads results from HBase by row key, without starting Spark.

    hbase_read.py tables                                # tables and an example key of each one
    hbase_read.py get format_issues 'gguf#20260415'     # one row
    hbase_read.py scan model_daily 'Qwen/Qwen3-8B#'     # rows whose key starts with the text
    hbase_read.py random model_daily --count 5          # random reads with the time of each one

Run it in the scheduler container:
    docker compose exec scheduler python3 scripts/hbase_read.py tables
"""
import argparse
import random
import sys
import time

import happybase

NAMESPACE = "bigdata"


def show(key: bytes, row: dict[bytes, bytes]) -> None:
    print(key.decode())
    for column, value in sorted(row.items()):
        print(f"  {column.decode().split(':', 1)[1]:<28} {value.decode()}")


def sample_keys(table: happybase.Table, count: int, scanned: int = 10_000) -> list[bytes]:
    "Chooses random keys among the first `scanned` rows."
    keys = [key for key, _ in table.scan(limit=scanned, filter="KeyOnlyFilter()")]
    return random.sample(keys, min(count, len(keys)))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--host", default="hbase-thrift")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("tables")
    get = commands.add_parser("get")
    get.add_argument("table")
    get.add_argument("key")
    scan = commands.add_parser("scan")
    scan.add_argument("table")
    scan.add_argument("prefix")
    scan.add_argument("--limit", type=int, default=30)
    rand = commands.add_parser("random")
    rand.add_argument("table")
    rand.add_argument("--count", type=int, default=5)
    args = parser.parse_args()

    connection = happybase.Connection(args.host, 9090, timeout=30_000)
    try:
        if args.command == "tables":
            for name in sorted(connection.tables()):
                if name.startswith(f"{NAMESPACE}:".encode()):
                    first = next(iter(connection.table(name).scan(limit=1)), None)
                    print(f"{name.decode():<28} {first[0].decode() if first else '(empty)'}")
            return 0

        table = connection.table(f"{NAMESPACE}:{args.table}")
        if args.command == "get":
            row = table.row(args.key.encode())
            if not row:
                print(f"No row '{args.key}'", file=sys.stderr)
                return 1
            show(args.key.encode(), row)
        elif args.command == "scan":
            found = 0
            for key, row in table.scan(row_prefix=args.prefix.encode(), limit=args.limit):
                show(key, row)
                found += 1
            print(f"{found} rows")
        else:
            for key in sample_keys(table, args.count):
                start = time.perf_counter()
                row = table.row(key)
                elapsed = (time.perf_counter() - start) * 1000
                show(key, row)
                print(f"  -- read in {elapsed:.1f} ms")
    finally:
        connection.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
