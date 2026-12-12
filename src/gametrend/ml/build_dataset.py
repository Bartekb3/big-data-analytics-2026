"""Build the archive dataset once: python -m gametrend.ml.build_dataset [--raw ...] [--out ...] [--window-hours N].

Thin I/O around dataset.py (the logic): reads the collector archive hour files and writes to the output
directory `hourly.parquet`, `buckets_5m.parquet`, `games.parquet` and `manifest.json` (file names in config.py).
Used by the EDA notebook and, later, the bootstrap training. Every file is written under a temporary name
and renamed when complete; the old manifest is removed first and the new one is written last, so a
directory with a manifest always holds one complete build, and an interrupted build leaves no manifest.
The wall clock is read only here, for the progress log.
"""

import argparse
import json
import logging
import os
import sys
import time
from collections import Counter
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from ..batch.hourly import METRIC_FIELDS
from ..mockapi.archive import hour_groups, merge_hour
from ..speed.writes import META_FIELDS
from . import config
from .dataset import COUNTERS, build

log = logging.getLogger("gametrend.ml.build_dataset")

TS = pa.timestamp("us", tz="UTC")
KEY = [("platform", pa.string()), ("id", pa.int64())]
HOURLY_SCHEMA = pa.schema(KEY + [("hour_ts", TS)]
                          + [(f, TS if f == "updated" else pa.int64()) for f in METRIC_FIELDS])
BUCKETS_SCHEMA = pa.schema(KEY + [("ts", TS), ("observed_at", TS), ("players", pa.int64()),
                                  ("visits", pa.int64())])
_GAMES_TYPES = {"created": TS, "released": TS, "genres": pa.list_(pa.string())}
_GAMES_FIELDS = list(dict.fromkeys(f for fields in META_FIELDS.values() for f in fields))
GAMES_SCHEMA = pa.schema(KEY + [("observed_at", TS)]
                         + [(f, _GAMES_TYPES.get(f, pa.string())) for f in _GAMES_FIELDS])


def _tmp(path: Path) -> Path:
    return path.with_name(path.name + ".tmp")


class AtomicParquet:
    """One Parquet file written in parts (row groups) under a temporary name, renamed by commit()."""

    def __init__(self, path: Path, schema: pa.Schema):
        self.path, self.schema, self.rows = path, schema, 0
        self.writer = pq.ParquetWriter(_tmp(path), schema)

    def write(self, rows: list[dict]) -> None:
        if rows:  # absent fields become nulls, never 0
            self.writer.write_table(pa.Table.from_pylist(rows, schema=self.schema))
            self.rows += len(rows)

    def commit(self) -> None:
        self.writer.close()
        os.replace(_tmp(self.path), self.path)

    def abort(self) -> None:
        self.writer.close()
        _tmp(self.path).unlink(missing_ok=True)


def _write_json(path: Path, data: dict) -> None:
    _tmp(path).write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(_tmp(path), path)


def archive_reader(raw_dir: Path, unreadable: dict):
    """(hours with archive files, read_hour) for the feeds of config.FEEDS under `raw_dir` (the collector's
    raw/ directory); read_hour(h) yields (feed, raw record) of hour h. Broken lines and files are counted in
    `unreadable`. Also used by the demo backfill."""
    groups = {feed: hour_groups(raw_dir / feed) if (raw_dir / feed).is_dir() else {} for feed in config.FEEDS}
    hours = sorted({h for g in groups.values() for h in g})
    if not hours:
        raise FileNotFoundError(f"no archive hour files of {', '.join(config.FEEDS)} under {raw_dir}")

    def read_hour(h):
        for feed in config.FEEDS:
            for rec in merge_hour(groups[feed].get(h, []), unreadable):
                rec.pop("_t", None)
                yield feed, rec

    return hours, read_hour


def write_dataset(raw_dir: Path, out_dir: Path, window_hours: int = config.DEFAULT_WINDOW_HOURS,
                  timer=time.monotonic) -> dict:
    """Build the dataset from `raw_dir` (the collector's raw/ directory) into `out_dir`; returns the manifest."""
    unreadable: dict = {}  # broken lines / files, counted by the archive reader
    hours, read_hour = archive_reader(raw_dir, unreadable)
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / config.MANIFEST_FILE).unlink(missing_ok=True)

    start = day_start = timer()

    def on_day(day, counts: Counter) -> None:
        nonlocal day_start
        now = timer()
        log.info("%s: %s (%.0f s)", day, ", ".join(f"{counts[c]} {c}" for c in COUNTERS), now - day_start)
        day_start = now

    files = {"hourly": AtomicParquet(out_dir / config.HOURLY_FILE, HOURLY_SCHEMA),
             "buckets_5m": AtomicParquet(out_dir / config.BUCKETS_FILE, BUCKETS_SCHEMA),
             "games": AtomicParquet(out_dir / config.GAMES_FILE, GAMES_SCHEMA)}

    def on_window(hourly_rows, bucket_rows) -> None:
        files["hourly"].write(hourly_rows)
        files["buckets_5m"].write(bucket_rows)

    try:
        result = build(read_hour, hours[0], hours[-1], window_hours, on_window, on_day)
        files["games"].write(result.games)
        for f in files.values():
            f.commit()
    except BaseException:
        for f in files.values():
            f.abort()
        raise

    manifest = {
        "archive": {"first_record": result.first_request, "last_record": result.last_request,
                    "first_hour": hours[0].isoformat(), "last_hour": hours[-1].isoformat()},
        "feeds": list(config.FEEDS),
        "window_hours": window_hours,
        "rows": {name: f.rows for name, f in files.items()},
        "files": {"hourly": config.HOURLY_FILE, "buckets_5m": config.BUCKETS_FILE, "games": config.GAMES_FILE},
        "records": {feed: {c: result.counts.get(feed, Counter())[c] for c in COUNTERS} for feed in config.FEEDS},
        "late_events": result.late_events,
        "unreadable": {"broken_lines": unreadable.get("broken_lines", 0),
                       "broken_files": unreadable.get("broken_files", 0)},
    }
    _write_json(out_dir / config.MANIFEST_FILE, manifest)
    log.info("done in %.0f s: %s rows -> %s", timer() - start,
             ", ".join(f"{n} {name}" for name, n in manifest["rows"].items()), out_dir)
    return manifest


def parse_args(argv=None):
    p = argparse.ArgumentParser(prog="python -m gametrend.ml.build_dataset",
                                description="Hourly rows, 5-minute buckets and game metadata from the collector archive.")
    p.add_argument("--raw", default=config.DEFAULT_RAW_DIR, help="collector raw/ directory (default: %(default)s)")
    p.add_argument("--out", default=config.DEFAULT_OUT_DIR, help="output directory (default: %(default)s)")
    p.add_argument("--window-hours", type=int, default=config.DEFAULT_WINDOW_HOURS,
                   help="hours aggregated per window; bounds memory, does not change the result (default: %(default)s)")
    return p.parse_args(argv)


def main(argv=None) -> int:
    logging.basicConfig(level=logging.INFO, stream=sys.stderr,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = parse_args(argv)
    try:
        write_dataset(Path(args.raw), Path(args.out), args.window_hours)
    except FileNotFoundError as e:
        log.error("%s", e)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
