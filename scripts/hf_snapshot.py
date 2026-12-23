#!/usr/bin/env python3
"""Saves today's Hugging Face snapshot to data/hf_snapshots/<date>.ndjson.gz.

The snapshot has the 10,000 most downloaded models and the models modified in the last 24 hours,
in the format of contracts/hf-models-snapshots.schema.json. NiFi does the same once a day, so this
script is needed only to collect snapshots while NiFi is not running. It uses only the standard
library, so it also runs outside Docker.

    hf_snapshot.py          # download and save
    hf_snapshot.py --load   # copy all saved snapshots to inbox/hf, NiFi sends them to Kafka
"""
import argparse
import gzip
import json
import os
import re
import shutil
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SNAPSHOTS = ROOT / "data" / "hf_snapshots"
INBOX = ROOT / "inbox" / "hf"

TOP_MODELS = 10_000
PAGE_SIZE = 1000
MAX_RECENT_PAGES = 100
FIELDS = ["createdAt", "lastModified", "tags", "likes", "downloads", "downloadsAllTime"]


def fetch_page(url: str) -> tuple[list[dict], str | None]:
    "Returns the models from one page and the address of the next page."
    headers = {"User-Agent": "hf-snapshot"}
    if os.environ.get("HF_TOKEN"):
        headers["Authorization"] = f"Bearer {os.environ['HF_TOKEN']}"
    for attempt in range(1, 4):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=120) as response:
                models = json.load(response)
                link = response.headers.get("Link") or ""
            break
        except (OSError, ValueError) as error:
            if attempt == 3:
                raise
            print(f"{error}, attempt {attempt} of 3", file=sys.stderr)
            time.sleep(60 if getattr(error, "code", None) == 429 else 10 * attempt)
    time.sleep(1)  # at most one request per second
    following = re.search(r'<([^>]+)>;\s*rel="next"', link)
    return models, following and following.group(1)


def pages(sort: str):
    url = f"https://huggingface.co/api/models?sort={sort}&direction=-1&limit={PAGE_SIZE}"
    url += "".join(f"&expand%5B%5D={field}" for field in FIELDS)
    while url:
        models, url = fetch_page(url)
        yield models


def to_record(model: dict, now: datetime) -> dict:
    return {
        "model_id": model["id"],
        "created_at": model["createdAt"],
        "tags": model.get("tags") or [],
        "likes": model.get("likes") or 0,
        "downloads_30d": model.get("downloads") or 0,
        "downloads_all_time": model.get("downloadsAllTime") or 0,
        "snapshot_date": f"{now:%Y-%m-%d}",
        "ingested_at": f"{now:%Y-%m-%dT%H:%M:%SZ}",
        "schema_version": 1,
    }


def take_snapshot() -> None:
    now = datetime.now(timezone.utc)
    since = f"{now - timedelta(hours=24):%Y-%m-%dT%H:%M:%S.000Z}"  # same format as in the API
    records: dict[str, dict] = {}
    for models in pages("downloads"):
        for model in models:
            if len(records) < TOP_MODELS:
                records.setdefault(model["id"], to_record(model, now))
        if len(records) >= TOP_MODELS:
            break
    top = len(records)
    for number, models in enumerate(pages("lastModified"), start=1):
        recent = [model for model in models if model["lastModified"] >= since]
        for model in recent:
            records.setdefault(model["id"], to_record(model, now))
        if len(recent) < len(models):
            break
        if number == MAX_RECENT_PAGES:
            raise RuntimeError(f"more than {MAX_RECENT_PAGES} pages of recently modified models")

    SNAPSHOTS.mkdir(parents=True, exist_ok=True)
    target = SNAPSHOTS / f"{now:%Y-%m-%d}.ndjson.gz"
    part = target.with_suffix(".part")
    with gzip.open(part, "wt", encoding="utf-8") as output:
        for record in records.values():
            output.write(json.dumps(record, ensure_ascii=False) + "\n")
    part.replace(target)
    print(f"{target.relative_to(ROOT)}: {top} top models and {len(records) - top} other modified models")


def load_snapshots() -> None:
    INBOX.mkdir(parents=True, exist_ok=True)
    for source in sorted(SNAPSHOTS.glob("*.ndjson.gz")):
        part = INBOX / f".{source.name}.part"
        shutil.copyfile(source, part)
        part.chmod(0o666)  # NiFi runs as another user
        part.replace(INBOX / source.name)
        print(f"{source.name} copied to {INBOX.relative_to(ROOT)}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--load", action="store_true", help="send the saved snapshots to NiFi")
    if parser.parse_args().load:
        load_snapshots()
    else:
        take_snapshot()
