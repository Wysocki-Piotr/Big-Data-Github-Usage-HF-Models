#!/usr/bin/env python3
"""Checks messages from a Kafka topic against its JSON Schema in contracts/ (integration stages 1 and 2).

    docker compose exec scheduler python3 scripts/check_kafka.py gh-events-filtered --count 500
"""
import argparse
import json
import subprocess
import sys
from pathlib import Path

from jsonschema import Draft202012Validator

ROOT = Path(__file__).resolve().parents[1]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("topic", choices=["gh-events-filtered", "hf-models-snapshots"])
    parser.add_argument("--count", type=int, default=500)
    args = parser.parse_args()

    schema = json.loads((ROOT / "contracts" / f"{args.topic}.schema.json").read_text(encoding="utf-8"))
    validator = Draft202012Validator(schema)
    # The consumer ends with an error code when there are fewer messages than --count
    result = subprocess.run(
        ["docker", "exec", "-e", "KAFKA_HEAP_OPTS=-Xmx128m", "bigdata-kafka",
         "/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server", "localhost:9092",
         "--topic", args.topic, "--from-beginning", "--max-messages", str(args.count), "--timeout-ms", "20000"],
        capture_output=True, text=True, encoding="utf-8",
    )
    messages = [line for line in result.stdout.split("\n") if line.strip()]
    if not messages:
        print(f"No messages in {args.topic}\n{result.stderr[-1000:]}", file=sys.stderr)
        return 1

    invalid = 0
    for number, message in enumerate(messages, start=1):
        errors = list(validator.iter_errors(json.loads(message)))
        if errors:
            invalid += 1
            print(f"message {number}: {errors[0].json_path}: {errors[0].message[:200]}")
    print(f"{args.topic}: {len(messages)} messages checked, {invalid} not valid")
    return 1 if invalid else 0


if __name__ == "__main__":
    sys.exit(main())
