"""MongoDB reads of the dashboard. Read-only, thin: the row logic is in views.py.

Collections: architecture/contracts/mongodb-collections.md. The client must be created with `tz_aware=True`.
"""

from datetime import datetime, timedelta

from bson.int64 import Int64
from pymongo import DESCENDING

from ..common.history import HistoryPoint, latest_observed_at, read_metrics
from ..common.metrics import BUCKET
from . import config

GAME_METRICS = "game_metrics"
GAMES = "games"
BV_MATCHES = "bv_matches"
MODEL_COEFFS = "model_coeffs"
MODEL_HEALTH = "model_health"
ID_CHUNK = 1000

_METRIC_FIELDS = {"_id": 0, "id": 1, "ts": 1, "observed_at": 1, "players": 1, "trend_score": 1, "growth_1h": 1,
                  "growth_3h": 1, "growth_24h": 1, "projection_3h": 1}


def _chunks(ids):
    ids = sorted({int(i) for i in ids})
    for i in range(0, len(ids), ID_CHUNK):
        yield [Int64(x) for x in ids[i:i + ID_CHUNK]]


class DashboardStore:
    def __init__(self, db):
        self.db = db

    def data_times(self) -> dict[str, datetime | None]:
        return {p: latest_observed_at(self.db, p) for p in ("roblox", "steam")}

    def recent_metrics(self, platform: str, data_now: datetime,
                       window: timedelta = config.TRENDING_WINDOW) -> list[dict]:
        """game_metrics documents that can be observed inside the window (a bucket starts at most 5 min before
        its observation)."""
        flt = {"platform": platform, "ts": {"$gte": data_now - window - BUCKET}}
        return list(self.db[GAME_METRICS].find(flt, _METRIC_FIELDS))

    def latest_with_players(self, platform: str, ids) -> dict[int, dict]:
        """Per game: its latest game_metrics document with players (no time limit)."""
        out = {}
        for chunk in _chunks(ids):
            pipeline = [{"$match": {"platform": platform, "id": {"$in": chunk}, "players": {"$ne": None}}},
                        {"$sort": {"id": 1, "ts": -1}},
                        {"$group": {"_id": "$id", "doc": {"$first": "$$ROOT"}}}]
            out |= {int(r["_id"]): r["doc"] for r in self.db[GAME_METRICS].aggregate(pipeline)}
        return out

    def latest_document(self, platform: str, game_id: int) -> dict | None:
        """Latest 5-minute document of a game (its projection_3h is the one shown)."""
        return self.db[GAME_METRICS].find_one({"platform": platform, "id": Int64(game_id)}, _METRIC_FIELDS,
                                              sort=[("ts", DESCENDING)])

    def games(self, platform: str, ids=None) -> dict[int, dict]:
        if ids is None:
            return {int(d["id"]): d for d in self.db[GAMES].find({"platform": platform}, {"_id": 0})}
        out = {}
        for chunk in _chunks(ids):
            out |= {int(d["id"]): d for d in self.db[GAMES].find({"platform": platform, "id": {"$in": chunk}},
                                                                 {"_id": 0})}
        return out

    def game(self, platform: str, game_id: int) -> dict | None:
        return self.db[GAMES].find_one({"platform": platform, "id": Int64(game_id)}, {"_id": 0})

    def matches(self) -> list[dict]:
        return list(self.db[BV_MATCHES].find({}, {"_id": 0}))

    def model_coeffs(self) -> list[dict]:
        return list(self.db[MODEL_COEFFS].find({}, {"_id": 0}))

    def model_health(self) -> list[dict]:
        return list(self.db[MODEL_HEALTH].find({}, {"_id": 0}))

    def history(self, platform: str, game_id: int, start: datetime, end: datetime) -> list[HistoryPoint]:
        return read_metrics(self.db, platform, Int64(game_id), start, end)
