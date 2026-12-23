"""History reads across 5-minute and hourly data, and the data time of a platform.

Rules: architecture/common/README.md (history read). Collections:
architecture/contracts/mongodb-collections.md (game_metrics, game_metrics_hourly).

`choose_per_hour` is pure; `read_metrics` and `latest_observed_at` are the thin MongoDB reads around it.
The database handle needs a client created with `tz_aware=True` (aware UTC datetimes).
"""

from dataclasses import dataclass
from datetime import datetime, timedelta

from pymongo import ASCENDING, DESCENDING

from gametrend.common.metrics import _check_ts, hour_start

GAME_METRICS = "game_metrics"
GAME_METRICS_HOURLY = "game_metrics_hourly"
FIVE_MIN = "5min"
HOURLY = "1h"
# Buckets read behind the latest one when looking for the latest observed_at: the latest bucket can hold only
# documents without player data (votes first), which have no observed_at
LATEST_LOOKBACK = timedelta(minutes=10)

_FIVE_MIN_FIELDS = {"_id": 0, "ts": 1, "players": 1, "updated": 1}
_HOURLY_FIELDS = {"_id": 0, "hour_ts": 1, "players": 1, "updated": 1}


@dataclass(frozen=True)
class HistoryPoint:
    ts: datetime                    # bucket start (5 min) or hour start (1 h)
    players: int | None             # None: no player data in the document (never 0 as a substitute)
    resolution: str                 # FIVE_MIN or HOURLY
    updated: datetime | None = None  # last developer update (Roblox); None when absent


def choose_per_hour(five_min_docs, hourly_docs) -> list[HistoryPoint]:
    """Per UTC hour: the hour's 5-minute documents (`ts`) if it has any, otherwise its hourly document
    (`hour_ts`). Documents without `players` still count as present; their point has `players` None.
    Result ordered by `ts`."""
    five = [HistoryPoint(_check_ts(d["ts"]), d.get("players"), FIVE_MIN, _optional_ts(d.get("updated")))
            for d in five_min_docs]
    hours_with_five = {hour_start(p.ts) for p in five}
    hourly = [HistoryPoint(_check_ts(d["hour_ts"]), d.get("players"), HOURLY, _optional_ts(d.get("updated")))
              for d in hourly_docs]
    points = five + [p for p in hourly if hour_start(p.ts) not in hours_with_five]
    return sorted(points, key=lambda p: (p.ts, p.resolution))


def _optional_ts(value) -> datetime | None:
    return None if value is None else _check_ts(value, "updated")


def read_metrics(db, platform: str, game_id: int, start: datetime, end: datetime) -> list[HistoryPoint]:
    """Player history of one game with point times in [start, end), see `choose_per_hour`."""
    start, end = _check_ts(start, "start"), _check_ts(end, "end")
    key = {"platform": platform, "id": game_id}
    five = db[GAME_METRICS].find({**key, "ts": {"$gte": start, "$lt": end}}, _FIVE_MIN_FIELDS,
                                 sort=[("ts", ASCENDING)])
    hourly = db[GAME_METRICS_HOURLY].find({**key, "hour_ts": {"$gte": start, "$lt": end}}, _HOURLY_FIELDS,
                                          sort=[("hour_ts", ASCENDING)])
    return choose_per_hour(list(five), list(hourly))


def latest_observed_at(db, platform: str) -> datetime | None:
    """Latest `observed_at` of the platform in game_metrics (its data time); None without data."""
    latest = db[GAME_METRICS].find_one({"platform": platform}, {"ts": 1}, sort=[("ts", DESCENDING)])
    if latest is None:
        return None
    flt = {"platform": platform, "ts": {"$gte": latest["ts"] - LATEST_LOOKBACK}}
    values = [d.get("observed_at") for d in db[GAME_METRICS].find(flt, {"observed_at": 1})]
    values = [v for v in values if v is not None]
    return max(values) if values else None
