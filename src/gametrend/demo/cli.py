"""Command line: python -m gametrend.demo backfill [--raw DIR] [--until ISO | --days N] [--window-hours N].

Thin layer: reads MONGO_URI (no .env loading, like matching), opens the archive and runs run.run_backfill.
Design and usage: architecture/demo/README.md, architecture/RUNNING.md.
"""

import argparse
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from ..ml import config as ml_config
from .run import DEFAULT_DAYS, DEFAULT_WINDOW_HOURS, BackfillError, default_until

log = logging.getLogger("gametrend.demo")

DATABASE = "gametrend"


def parse_until(value: str) -> datetime:
    """`--until` -> aware UTC datetime; a value without a time zone is refused (it would be read as local)."""
    ts = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if ts.tzinfo is None:
        raise ValueError(f"--until needs a time zone, e.g. {value}Z")
    return ts.astimezone(timezone.utc)


def parse_args(argv=None):
    p = argparse.ArgumentParser(prog="python -m gametrend.demo")
    sub = p.add_subparsers(dest="command", required=True)
    b = sub.add_parser("backfill", help="fill MongoDB from the collector archive up to T0, as speed and batch would")
    b.add_argument("--raw", default=ml_config.DEFAULT_RAW_DIR, help="collector raw/ directory (default: %(default)s)")
    when = b.add_mutually_exclusive_group()
    when.add_argument("--until", help="T0, a full UTC hour, e.g. 2026-11-08T19:00:00Z")
    when.add_argument("--days", type=int, default=DEFAULT_DAYS,
                      help="T0 = first archive hour + this many days (default: %(default)s)")
    b.add_argument("--window-hours", type=int, default=DEFAULT_WINDOW_HOURS,
                   help="archive hours per window (one speed micro-batch); bounds memory (default: %(default)s)")
    return p.parse_args(argv)


def main(argv=None) -> int:
    logging.basicConfig(level=logging.INFO, stream=sys.stderr,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = parse_args(argv)
    uri = os.environ.get("MONGO_URI", "")
    if not uri:
        log.error("environment variable MONGO_URI is not set")
        return 1
    from pymongo import MongoClient

    from ..ml.build_dataset import archive_reader
    from .run import MongoBackfillStore, run_backfill

    unreadable: dict = {}
    try:
        hours, read_hour = archive_reader(Path(args.raw), unreadable)
        until = parse_until(args.until) if args.until else default_until(hours[0], args.days)
        client = MongoClient(uri, tz_aware=True)
        report = run_backfill(read_hour, hours, until, MongoBackfillStore(client[DATABASE]), args.window_hours)
    except (FileNotFoundError, BackfillError, ValueError) as exc:
        log.error("%s", exc)
        return 1
    if unreadable:
        log.warning("unreadable archive parts: %s", unreadable)
    log.info(report.format())
    return 0
