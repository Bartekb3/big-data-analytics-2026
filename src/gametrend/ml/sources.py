"""Input of a training run, read for the ranges of training.read_ranges. Thin I/O.

Two sources give the same `TrainingData` (plain Python values, absent = None, UTC datetimes):
- `FileSource`: the archive dataset of build_dataset.py (bootstrap run), Parquet files cut to the ranges;
- `MongoSource`: game_metrics_hourly, game_metrics and games (daily retraining), with pymongo.
Design: architecture/ml/README.md#training-runs.
"""

import json
from datetime import datetime, timezone
from pathlib import Path

from . import config
from .training import PLATFORMS, Ranges, TrainingData

HOURLY_FIELDS = ("platform", "id", "hour_ts", "players", "up", "down")
BUCKET_FIELDS = ("platform", "id", "ts", "observed_at", "players")
GAME_FIELDS = ("platform", "id", "genre_l1", "created")
_TIME_FIELDS = ("hour_ts", "ts", "observed_at", "created")
_INT_FIELDS = ("id", "players", "up", "down")


def normalize_row(row: dict, fields) -> dict:
    """One record of either source -> plain values: ints as int (BSON Long, numpy), datetimes in UTC."""
    out = {}
    for f in fields:
        v = row.get(f)
        if v is not None and f in _TIME_FIELDS:
            if not isinstance(v, datetime) or v.tzinfo is None:
                raise ValueError(f"{f} must be a timezone-aware datetime, got {v!r}")
            v = v.astimezone(timezone.utc)
        elif v is not None and f in _INT_FIELDS:
            v = int(v)
        out[f] = v
    return out


def games_index(rows) -> dict[tuple[str, int], dict]:
    out = {}
    for row in rows:
        r = normalize_row(row, GAME_FIELDS)
        out[(r["platform"], r["id"])] = {"genre_l1": r["genre_l1"], "created": r["created"]}
    return out


class ManifestError(Exception):
    pass


class FileSource:
    """The archive dataset directory (hourly.parquet, buckets_5m.parquet, games.parquet, manifest.json)."""

    def __init__(self, directory: str | Path):
        self.dir = Path(directory)

    def manifest(self) -> dict:
        path = self.dir / config.MANIFEST_FILE
        if not path.is_file():
            raise ManifestError(f"{path} not found: build the dataset first (python -m gametrend.ml.build_dataset); "
                                "a directory without a manifest holds no complete build")
        return json.loads(path.read_text(encoding="utf-8"))

    def _read(self, name: str, fields, time_field: str | None = None, start=None, end=None) -> list[dict]:
        import pyarrow as pa
        import pyarrow.compute as pc
        import pyarrow.parquet as pq

        table = pq.read_table(self.dir / name, columns=list(fields))
        if time_field is not None:
            col = table[time_field]
            lo, hi = pa.scalar(start, type=col.type), pa.scalar(end, type=col.type)
            table = table.filter(pc.and_(pc.greater_equal(col, lo), pc.less(col, hi)))
        return [normalize_row(r, fields) for r in table.to_pylist()]

    def load(self, ranges: Ranges) -> TrainingData:
        return TrainingData(
            hourly=self._read(config.HOURLY_FILE, HOURLY_FIELDS, "hour_ts", ranges.hourly_from, ranges.hourly_to),
            buckets=self._read(config.BUCKETS_FILE, BUCKET_FIELDS, "ts", ranges.buckets_from, ranges.buckets_to),
            games=games_index(self._read(config.GAMES_FILE, GAME_FIELDS)),
        )


class MongoSource:
    """The MongoDB collections; `db` is a pymongo Database of a client opened with tz_aware=True."""

    def __init__(self, db):
        self.db = db

    @staticmethod
    def _projection(fields) -> dict:
        return {"_id": 0, **{f: 1 for f in fields}}

    def hourly(self, start: datetime, end: datetime) -> list[dict]:
        rows = []
        for platform in PLATFORMS:
            cursor = self.db["game_metrics_hourly"].find({"platform": platform, "hour_ts": {"$gte": start, "$lt": end}},
                                                         self._projection(HOURLY_FIELDS))
            rows.extend(normalize_row(d, HOURLY_FIELDS) for d in cursor)
        return rows

    def buckets(self, start: datetime, end: datetime) -> list[dict]:
        rows = []
        for platform in PLATFORMS:  # the {platform, ts} index
            cursor = self.db["game_metrics"].find({"platform": platform, "ts": {"$gte": start, "$lt": end}},
                                                  self._projection(BUCKET_FIELDS))
            # a document without observed_at has no player data (votes arrived first)
            rows.extend(normalize_row(d, BUCKET_FIELDS) for d in cursor if d.get("observed_at") is not None)
        return rows

    def load(self, ranges: Ranges) -> TrainingData:
        return TrainingData(hourly=self.hourly(ranges.hourly_from, ranges.hourly_to),
                            buckets=self.buckets(ranges.buckets_from, ranges.buckets_to),
                            games=games_index(self.db["games"].find({}, self._projection(GAME_FIELDS))))
