"""Command line: python -m gametrend.demo backfill [--raw DIR] [--until ISO | --days N] [--window-hours N]
[--no-matching].

Thin layer: reads MONGO_URI (no .env loading, like matching), opens the archive and runs run.run_backfill, then
one matching run whose searches are answered from the archive (matching.search.ArchiveSearcher).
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
    b.add_argument("--no-matching", action="store_true",
                   help="skip the matching run after the backfill (bv_matches stay empty)")
    m = sub.add_parser("match", help="only the matching run of the backfill, on the MongoDB already backfilled")
    m.add_argument("--raw", default=ml_config.DEFAULT_RAW_DIR, help="collector raw/ directory (default: %(default)s)")
    return p.parse_args(argv)


def run_archive_matching(client, raw_dir: Path) -> int:
    """One matching run on the backfilled MongoDB, searches answered from the archive; thresholds as for
    `python -m gametrend.matching run` (defaults, or MATCHING_THRESHOLD_* from the environment)."""
    from ..matching import config as matching_config
    from ..matching.run import MatchingError, run_matching
    from ..matching.search import ArchiveSearcher, SearchError
    from ..matching.store import MatchStore

    try:
        settings = matching_config.settings_from_env(require_mongo=False)
        report = run_matching(MatchStore(client, client[DATABASE]), ArchiveSearcher.from_raw(raw_dir),
                              settings.thresholds)
    except (ValueError, SearchError, MatchingError) as exc:
        log.error("matching: %s; bv_matches unchanged (the backfill itself is complete)", exc)
        return 1
    log.info("matching: %s", report.format())
    return 0


def main(argv=None) -> int:
    logging.basicConfig(level=logging.INFO, stream=sys.stderr,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = parse_args(argv)
    uri = os.environ.get("MONGO_URI", "")
    if not uri:
        log.error("environment variable MONGO_URI is not set")
        return 1
    from pymongo import MongoClient

    if args.command == "match":
        return run_archive_matching(MongoClient(uri, tz_aware=True), Path(args.raw))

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
    if args.no_matching:
        return 0
    return run_archive_matching(client, Path(args.raw))
