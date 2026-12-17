"""Synthetic training input for the ml training tests: the same data as builder files, as MongoDB documents
(fake collections) and as plain rows; a numpy stand-in for the Spark fit."""

import json
import math
import random
from datetime import date, datetime, timedelta, timezone

from bson.int64 import Int64

H = timedelta(hours=1)
FIVE = timedelta(minutes=5)

# Same days as the real bootstrap: 5 Nov partial (19 hours: the trailing window of early 6 Nov rows is
# short), 6-9 Nov training, 10 Nov evaluation, 11 Nov up to 02:00 (projection targets of the last hours of E)
FIRST_HOUR = datetime(2026, 11, 5, 5, tzinfo=timezone.utc)
LAST_HOUR = datetime(2026, 11, 11, 2, tzinfo=timezone.utc)
TRAIN_DAYS = [date(2026, 11, d) for d in (6, 7, 8, 9)]
E = date(2026, 11, 10)
ROBLOX_IDS = list(range(1, 9))
STEAM_IDS = [730, 570, 440, 1172470, 578080, 252490]
GENRES = ["Action", "RPG", "Sim", "Obby"]


def utc(d: int, hh: int, mm: int = 0) -> datetime:
    return datetime(2026, 11, d, hh, mm, tzinfo=timezone.utc)


def numpy_fit(X, y):
    """Ordinary least squares with an intercept (stand-in for spark_fit outside the Spark image)."""
    import numpy as np

    A = np.column_stack([np.asarray(X, dtype=float), np.ones(len(X))])
    sol, *_ = np.linalg.lstsq(A, np.asarray(y, dtype=float), rcond=None)
    return [float(c) for c in sol[:-1]], float(sol[-1])


def _players(rng: random.Random, base: float, ts: datetime) -> int:
    daily = 1 + 0.6 * math.sin(2 * math.pi * (ts.hour + ts.minute / 60) / 24)
    return max(0, int(base * daily * rng.uniform(0.85, 1.15)))


def dataset(seed: int = 3, first_hour: datetime = FIRST_HOUR, last_hour: datetime = LAST_HOUR,
            skip_hours=frozenset()):
    """(hourly rows, bucket rows, games rows) as plain values, absent fields left out."""
    rng = random.Random(seed)
    games = []
    bases = {}
    for i, gid in enumerate(ROBLOX_IDS):
        bases[("roblox", gid)] = 50 * (i + 1)
        g = {"platform": "roblox", "id": gid, "observed_at": first_hour, "name": f"R{gid}",
             "created": utc(1, 0) - timedelta(days=30 * (i + 1))}
        if i != 7:  # one game without genre_l1
            g["genre_l1"] = GENRES[i % len(GENRES)]
        games.append(g)
    for i, gid in enumerate(STEAM_IDS):
        bases[("steam", gid)] = 400 * (i + 1)
        games.append({"platform": "steam", "id": gid, "observed_at": first_hour, "name": f"S{gid}",
                      "genres": ["Action"]})
    hourly = []
    h = first_hour
    while h <= last_hour:
        if h not in skip_hours:
            for (platform, gid), base in sorted(bases.items()):
                row = {"platform": platform, "id": gid, "hour_ts": h, "players": _players(rng, base, h)}
                if platform == "roblox":
                    row["up"] = 100 * gid + rng.randint(0, 50)
                    row["down"] = 10 + gid + rng.randint(0, 20)
                hourly.append(row)
        h += H
    buckets = []
    ts = datetime(2026, 11, 8, 23, 40, tzinfo=timezone.utc)  # read_ranges: start of E - 24 h - 20 min
    while ts <= last_hour + H:
        for (platform, gid), base in sorted(bases.items()):
            if rng.random() < 0.03:
                continue  # some missing buckets
            buckets.append({"platform": platform, "id": gid, "ts": ts, "observed_at": ts + timedelta(seconds=70),
                            "players": _players(rng, base, ts)})
        ts += FIVE
    return hourly, buckets, games


def write_files(directory, hourly, buckets, games, first_hour=FIRST_HOUR, last_hour=LAST_HOUR, manifest=True):
    """The builder's files (same schemas) and manifest."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    from gametrend.ml import config
    from gametrend.ml.build_dataset import BUCKETS_SCHEMA, GAMES_SCHEMA, HOURLY_SCHEMA

    directory.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(hourly, schema=HOURLY_SCHEMA), directory / config.HOURLY_FILE)
    pq.write_table(pa.Table.from_pylist(buckets, schema=BUCKETS_SCHEMA), directory / config.BUCKETS_FILE)
    pq.write_table(pa.Table.from_pylist(games, schema=GAMES_SCHEMA), directory / config.GAMES_FILE)
    if manifest:
        (directory / config.MANIFEST_FILE).write_text(json.dumps(
            {"archive": {"first_hour": first_hour.isoformat(), "last_hour": last_hour.isoformat()}}), encoding="utf-8")


# --- fake MongoDB ----------------------------------------------------------------------------------------

def _matches(doc: dict, flt: dict) -> bool:
    for key, cond in flt.items():
        value = doc.get(key)
        if isinstance(cond, dict):
            for op, bound in cond.items():
                if value is None:
                    return False
                if op == "$gte" and not value >= bound:
                    return False
                if op == "$lt" and not value < bound:
                    return False
                if op not in ("$gte", "$lt"):
                    raise NotImplementedError(op)
        elif value != cond:
            return False
    return True


class FakeCollection:
    def __init__(self, docs=()):
        self.docs = [dict(d) for d in docs]

    def find(self, flt=None, projection=None):
        for d in self.docs:
            if _matches(d, flt or {}):
                if projection:
                    yield {k: v for k, v in d.items() if projection.get(k)}
                else:
                    yield dict(d)

    def find_one(self, flt=None, projection=None):
        return next(self.find(flt, projection), None)


class FakeDB(dict):
    def __missing__(self, name):
        self[name] = FakeCollection()
        return self[name]


def _bson(doc: dict, longs=("id", "up", "down")) -> dict:
    return {k: Int64(v) if k in longs else v for k, v in doc.items()}


def fake_db(hourly, buckets, games) -> FakeDB:
    """The same data as MongoDB documents: ids and votes as Long, absent fields left out, an _id."""
    db = FakeDB()
    db["game_metrics_hourly"] = FakeCollection({"_id": i, **_bson(d)} for i, d in enumerate(hourly))
    db["game_metrics"] = FakeCollection({"_id": i, **_bson(d)} for i, d in enumerate(buckets))
    db["games"] = FakeCollection({"_id": i, **_bson(d)} for i, d in enumerate(games))
    return db


class FakeModels:
    """has_coeffs / write of retrain.MongoModelStore, in memory."""

    def __init__(self, existing=()):
        self.keys = set(existing)
        self.written = []

    def has_coeffs(self, model, platform, source, trained_at):
        return (model, platform, source, trained_at) in self.keys

    def write(self, result):
        c = result.coeffs
        self.keys.add((c["model"], c["platform"], c["source"], c["trained_at"]))
        self.written.append(result)
