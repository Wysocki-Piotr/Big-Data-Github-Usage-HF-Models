#!/usr/bin/env python3
"""Downloads hourly GH Archive files to inbox/gh, where NiFi picks them up and deletes them.

    gh_archive.py hourly                                      # run by cron every 20 minutes
    gh_archive.py backfill --from 2026-03-01 --to 2026-05-31  # both days included, UTC

Downloaded hours are remembered in data/state/gh_done.txt, so an interrupted backfill
continues where it stopped and no hour is sent to NiFi twice.
"""
import argparse
import csv
import json
import os
import shutil
import sys
import time
import urllib.error
import urllib.request
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
INBOX = ROOT / "inbox" / "gh"
STATE = ROOT / "data" / "state"
DONE_FILE = STATE / "gh_done.txt"
PENDING_FILE = STATE / "gh_pending.json"
MISSING_FILE = ROOT / "logs" / "missing_hours.csv"

PUBLISH_DELAY_HOURS = 2  # GH Archive publishes with a delay
LOOKBACK_HOURS = 24  # the hourly job also fills gaps, e.g. after the computer was off
MAX_NOT_FOUND = 4  # the first attempt and 3 retries, 20 minutes apart (cron)
MIN_FREE_BYTES = 3 * 1024**3


class NotPublished(Exception):
    "The file does not exist on the server (404)."


def log(message: str) -> None:
    print(f"{datetime.now(timezone.utc):%Y-%m-%dT%H:%M:%SZ} {message}", flush=True)


def hour_name(moment: datetime) -> str:
    "GH Archive writes hours without a leading zero, e.g. 2026-03-10-3."
    return f"{moment:%Y-%m-%d}-{moment.hour}"


def read_done() -> set[str]:
    return set(DONE_FILE.read_text(encoding="utf-8").split()) if DONE_FILE.exists() else set()


def mark_done(hour: str) -> None:
    with DONE_FILE.open("a", encoding="utf-8") as output:
        output.write(hour + "\n")


def mark_missing(hour: str, reason: str) -> None:
    is_new = not MISSING_FILE.exists()
    with MISSING_FILE.open("a", newline="", encoding="utf-8") as output:
        writer = csv.writer(output)
        if is_new:
            writer.writerow(["hour_utc", "reason", "logged_at"])
        writer.writerow([hour, reason, f"{datetime.now(timezone.utc):%Y-%m-%dT%H:%M:%SZ}"])
    log(f"{hour}: missing ({reason}), written to {MISSING_FILE.relative_to(ROOT)}")


def download(hour: str) -> None:
    "Downloads one file. It gets its final name only when complete, so NiFi never reads a partial one."
    target = INBOX / f"{hour}.json.gz"
    part = INBOX / f".{hour}.part"
    request = urllib.request.Request(
        f"https://data.gharchive.org/{hour}.json.gz", headers={"User-Agent": "gharchive-downloader"}
    )
    try:
        with urllib.request.urlopen(request, timeout=120) as response, part.open("wb") as output:
            shutil.copyfileobj(response, output, 1024 * 1024)
            expected = response.headers.get("Content-Length")
        size = part.stat().st_size
        if expected is not None and size != int(expected):
            raise OSError(f"incomplete file: {size} of {expected} bytes")
        part.chmod(0o666)  # NiFi runs as another user
        part.replace(target)
    except urllib.error.HTTPError as error:
        if error.code == 404:
            raise NotPublished(hour) from error
        raise
    finally:
        part.unlink(missing_ok=True)
    mark_done(hour)
    log(f"{hour}: downloaded, {size / 1e6:.1f} MB")


def run_hourly() -> int:
    """Tries every missing hour of the last day once; cron repeats it.

    PENDING_FILE keeps the number of 404 answers per hour. Network errors do not count,
    so the hours are tried again when the connection is back.
    """
    pending = json.loads(PENDING_FILE.read_text(encoding="utf-8")) if PENDING_FILE.exists() else {}
    done = read_done()
    missing = set()
    if MISSING_FILE.exists():
        with MISSING_FILE.open(newline="", encoding="utf-8") as source:
            missing = {row["hour_utc"] for row in csv.DictReader(source)}

    newest = datetime.now(timezone.utc) - timedelta(hours=PUBLISH_DELAY_HOURS)
    window = [hour_name(newest - timedelta(hours=n)) for n in range(LOOKBACK_HOURS)]
    errors = 0
    for hour in dict.fromkeys([*window, *pending]):
        if hour in done or hour in missing:
            pending.pop(hour, None)
            continue
        try:
            download(hour)
            pending.pop(hour, None)
        except NotPublished:
            pending[hour] = pending.get(hour, 0) + 1
            log(f"{hour}: not published yet, attempt {pending[hour]} of {MAX_NOT_FOUND}")
            if pending[hour] >= MAX_NOT_FOUND:
                mark_missing(hour, "404")
                del pending[hour]
        except OSError as error:
            pending.setdefault(hour, 0)
            errors += 1
            log(f"{hour}: {error}, will be tried again")
    PENDING_FILE.write_text(json.dumps(pending), encoding="utf-8")
    return 1 if errors else 0


def wait_for_space(max_files: int) -> None:
    "The whole backfill takes tens of GB, so new files are downloaded only as fast as NiFi deletes them."
    announced = False
    while True:
        waiting = sum(1 for _ in INBOX.glob("*.json.gz"))
        free = shutil.disk_usage(INBOX).free
        if waiting < max_files and free > MIN_FREE_BYTES:
            return
        if not announced:
            log(f"waiting: {waiting} files in the inbox, {free / 1e9:.1f} GB free")
            announced = True
        time.sleep(5)


def run_backfill(first: date, last: date, max_files: int) -> int:
    done = read_done()
    hours = [
        f"{first + timedelta(days=day)}-{hour}" for day in range((last - first).days + 1) for hour in range(24)
    ]
    todo = [hour for hour in hours if hour not in done]
    log(f"backfill {first} - {last}: {len(todo)} of {len(hours)} hours to download")
    failed = 0
    for number, hour in enumerate(todo, start=1):
        wait_for_space(max_files)
        for attempt in range(1, 4):
            try:
                download(hour)
                break
            except NotPublished:
                failed += 1
                mark_missing(hour, "404")
                break
            except OSError as error:
                log(f"{hour}: {error}, attempt {attempt} of 3")
                if attempt == 3:
                    failed += 1
                    mark_missing(hour, str(error))
                else:
                    time.sleep(30 * attempt)
        if number % 24 == 0:
            log(f"progress: {number} of {len(todo)}")
    log(f"backfill finished, {failed} hours missing")
    return 1 if failed else 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("hourly", help="download the newest hours")
    backfill = commands.add_parser("backfill", help="download a range of days")
    backfill.add_argument("--from", dest="first", type=date.fromisoformat, required=True)
    backfill.add_argument("--to", dest="last", type=date.fromisoformat, required=True)
    backfill.add_argument("--max-files", type=int, default=6, help="files waiting in the inbox (default: 6)")
    args = parser.parse_args()

    for directory in (INBOX, STATE, MISSING_FILE.parent):
        os.makedirs(directory, exist_ok=True)
    if args.command == "hourly":
        return run_hourly()
    if args.last < args.first:
        parser.error("--to is earlier than --from")
    return run_backfill(args.first, args.last, args.max_files)


if __name__ == "__main__":
    sys.exit(main())
