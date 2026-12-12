"""What speed reads per micro-batch (architecture/speed/README.md, Inputs and Scoring), as plain filters and
pipelines built here, so the bounds are tested without MongoDB.

`game_metrics` history: ranges are computed per game, then merged (all closed, touching ranges merged) into
one query per platform. Reading a bit too much is harmless: the exact choice (predecessor `ts < first ts`,
growth and projection references +-15 min) is made by the pure functions afterwards.

`games` and `game_metrics_hourly` (trend score features, Roblox): one `find` and one aggregation. The
aggregation keeps as little logic as possible in MQL (the window filter, `$ln`, `$top`): per game and target
hour it returns the raw parts, and common.features.trailing_from_parts turns them into `Trailing`.
"""

from datetime import datetime, timedelta

from bson.int64 import Int64

from ..common.features import REFERENCE_OFFSETS, TRAILING_WINDOW
from ..common.metrics import BUCKET, GROWTH_HORIZONS, GROWTH_TOLERANCE, MAX_VISIT_GAP, Observation, hour_start

# observed_at lies in [ts, ts + 5 min), so a document's ts can be up to 5 min before its observed_at
_TS_LAG = BUCKET

HISTORY_PROJECTION = {"_id": 0, "platform": 1, "id": 1, "ts": 1, "observed_at": 1, "players": 1, "visits": 1}
GAMES_PROJECTION = {"_id": 0, "id": 1, "genre_l1": 1, "created": 1}
_HOUR = timedelta(hours=1)

Range = tuple[datetime, datetime]


def predecessor_range(first: Observation) -> Range:
    """`ts` range holding the predecessor of the first bucket for `new_visits` (at most 1 h older)."""
    return first.bucket - MAX_VISIT_GAP - _TS_LAG, first.bucket


def growth_range(first: Observation, last: Observation, horizon: timedelta) -> Range:
    """`ts` range holding every growth reference of the buckets first..last for one horizon."""
    return (first.observed_at - horizon - GROWTH_TOLERANCE - _TS_LAG,
            last.observed_at - horizon + GROWTH_TOLERANCE)


def level_range(first: Observation, last: Observation, hours: int) -> Range:
    """`ts` range holding every projection reference `hours` before the buckets first..last: the observation
    nearest to `ts - k h` on `observed_at`, +-15 min, anchored on the bucket start `ts`."""
    k = hours * _HOUR
    return first.bucket - k - GROWTH_TOLERANCE - _TS_LAG, last.bucket - k + GROWTH_TOLERANCE


def game_ranges(buckets: list[Observation]) -> list[Range]:
    """History ranges of one game; `buckets` are its micro-batch buckets in time order (latest_per_bucket).
    The 24 h projection reference lies almost entirely within the 24 h growth range; the 21 h one adds reading."""
    if not buckets:
        return []
    first, last = buckets[0], buckets[-1]
    ranges = [growth_range(first, last, h) for h in GROWTH_HORIZONS.values()]
    ranges.extend(level_range(first, last, k) for k in REFERENCE_OFFSETS)
    if any(b.visits is not None for b in buckets):
        ranges.append(predecessor_range(first))
    return ranges


def merge_ranges(ranges) -> list[Range]:
    """Union of closed ranges, sorted; overlapping and touching ranges become one."""
    merged: list[list[datetime]] = []
    for start, end in sorted(ranges):
        if start > end:
            raise ValueError(f"empty range {start} > {end}")
        if merged and start <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], end)
        else:
            merged.append([start, end])
    return [(s, e) for s, e in merged]


def history_filter(platform: str, ids, ranges) -> dict | None:
    """MongoDB filter for the history of `ids` within the merged `ranges`; None when nothing is needed."""
    merged = merge_ranges(ranges)
    ids = sorted(set(ids))
    if not merged or not ids:
        return None
    return {
        "platform": platform,
        "id": {"$in": [Int64(i) for i in ids]},
        "$or": [{"ts": {"$gte": s, "$lte": e}} for s, e in merged],
    }


def games_filter(ids) -> dict | None:
    """`games` of the Roblox games of the micro-batch (`genre_l1`, `created`)."""
    ids = sorted(set(ids))
    if not ids:
        return None
    return {"platform": "roblox", "id": {"$in": [Int64(i) for i in ids]}}


def target_hours(times) -> list[datetime]:
    """The distinct UTC hours of the given times (bucket starts), in order."""
    return sorted({hour_start(ts) for ts in times})


def trailing_pipeline(ids, times) -> list[dict] | None:
    """Aggregation on `game_metrics_hourly`: per Roblox game and target hour H (the hour of each bucket), the
    documents with `hour_ts` in `[H - 7 d, H)` give `n_hours` (documents with players), `level_sum`
    (sum of ln(1 + players)) and `votes` (`up`, `down` of the latest document with `up + down > 0`; `at` is
    null when there is none). None when nothing is needed."""
    ids = sorted(set(ids))
    hours = target_hours(times)
    if not ids or not hours:
        return None
    windows = [{"h": h, "lo": h - TRAILING_WINDOW} for h in hours]
    has_players = {"$isNumber": "$players"}
    usable_votes = {"$and": [{"$isNumber": "$up"}, {"$isNumber": "$down"}, {"$gt": [{"$add": ["$up", "$down"]}, 0]}]}
    return [
        {"$match": {"platform": "roblox", "id": {"$in": [Int64(i) for i in ids]},
                    "hour_ts": {"$gte": windows[0]["lo"], "$lt": windows[-1]["h"]}}},
        {"$project": {
            "_id": 0, "id": 1, "players": 1, "up": 1, "down": 1,
            "vote_at": {"$cond": [usable_votes, "$hour_ts", None]},
            "target": {"$filter": {"input": windows, "as": "w", "cond": {
                "$and": [{"$gte": ["$hour_ts", "$$w.lo"]}, {"$lt": ["$hour_ts", "$$w.h"]}]}}},
        }},
        {"$unwind": "$target"},
        {"$group": {
            "_id": {"id": "$id", "hour": "$target.h"},
            "n_hours": {"$sum": {"$cond": [has_players, 1, 0]}},
            "level_sum": {"$sum": {"$cond": [has_players, {"$ln": {"$add": [1, "$players"]}}, 0]}},
            "votes": {"$top": {"sortBy": {"vote_at": -1},
                               "output": {"at": "$vote_at", "up": "$up", "down": "$down"}}},
        }},
    ]
