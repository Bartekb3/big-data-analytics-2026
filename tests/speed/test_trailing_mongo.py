"""The `game_metrics_hourly` aggregation of speed against the training code, on a real MongoDB.

Marker `mongo`: needs `MONGO_URI` (set in the speed container); skipped without it. Commands:
architecture/RUNNING.md#running-tests. Each run uses its own temporary database and drops it.
"""

import math
import os
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from bson.int64 import Int64

from gametrend.common.features import HourlyHistory, HourlyPoint
from gametrend.speed.job import GAME_METRICS_HOURLY, MongoStore
from gametrend.speed.scoring import NO_TRAILING, trailing_by_game
from gametrend.speed.windows import trailing_pipeline

pytestmark = pytest.mark.mongo

H = timedelta(hours=1)
D7 = timedelta(days=7)
H1 = datetime(2026, 11, 10, 12, tzinfo=timezone.utc)
H2 = H1 + H


@pytest.fixture
def db():
    uri = os.environ.get("MONGO_URI")
    if not uri:
        pytest.skip("MONGO_URI is not set: run in the speed container (architecture/RUNNING.md#running-tests)")
    from pymongo import MongoClient

    client = MongoClient(uri, tz_aware=True, serverSelectionTimeoutMS=10_000)
    name = f"gametrend_test_{uuid.uuid4().hex[:12]}"
    try:
        yield client[name]
    finally:
        client.drop_database(name)
        client.close()


def _games() -> dict[int, list[HourlyPoint]]:
    full = []  # every hour around both windows, with gaps in players and in votes
    hour, i = H1 - D7 - 3 * H, 0
    while hour <= H2 + H:
        players = None if i % 11 == 0 else (i * 37) % 500
        up = down = None
        if i % 7 == 0:
            up, down = 0, 0           # votes present but not usable (up + down = 0)
        elif i % 5 == 0:
            up, down = 3 * i, i % 4
        full.append(HourlyPoint(hour, players, up, down))
        hour, i = hour + H, i + 1
    return {
        1: full,
        2: [HourlyPoint(H1 - 2 * H, None, 5, 1), HourlyPoint(H1 - H, None, 0, 0)],      # votes only: no players
        3: [HourlyPoint(H1 - D7 - H, 1000), HourlyPoint(H1 - D7, 0),                   # window edges, no votes
            HourlyPoint(H1 - H, 7), HourlyPoint(H1, 900)],
        4: [],                                                                          # no hourly documents
    }


def _insert(db, games):
    docs = []
    for gid, points in games.items():
        for p in points:
            d = {"platform": "roblox", "id": Int64(gid), "hour_ts": p.hour_ts}
            if p.players is not None:
                d["players"] = p.players
            if p.up is not None:
                d["up"], d["down"] = Int64(p.up), Int64(p.down)
            docs.append(d)
    docs.append({"platform": "steam", "id": Int64(1), "hour_ts": H1 - H, "players": 10**6})  # other platform
    db[GAME_METRICS_HOURLY].insert_many(docs)
    db[GAME_METRICS_HOURLY].create_index([("platform", 1), ("id", 1), ("hour_ts", 1)], unique=True)


def test_aggregation_equals_the_training_trailing_values(db):
    games = _games()
    _insert(db, games)
    pipeline = trailing_pipeline(games.keys(), [H1 + 5 * timedelta(minutes=1), H2 + 55 * timedelta(minutes=1)])
    trailing = trailing_by_game(MongoStore(db).aggregate_hourly(pipeline))

    for gid, points in games.items():
        history = HourlyHistory(points)
        for hour in (H1, H2):
            got = trailing.get(gid, {}).get(hour, NO_TRAILING)
            want = history.trailing(hour)
            assert got.n_hours == want.n_hours, (gid, hour)
            assert got.like_ratio == want.like_ratio, (gid, hour)
            if want.level is None:
                assert got.level is None, (gid, hour)
            else:
                assert math.isclose(got.level, want.level, rel_tol=1e-12), (gid, hour)

    # the window edges, spelled out: [H - 7 d, H) per target hour
    assert trailing[3][H1].n_hours == 2       # H1 - 7 d and H1 - 1 h; not H1 - 7 d - 1 h, not H1 itself
    assert trailing[3][H2].n_hours == 2       # H1 - 1 h and H1
    assert trailing[3][H1].like_ratio == 0.5  # no votes at all
    assert trailing[2][H1].n_hours == 0 and trailing[2][H1].level is None
    assert trailing[2][H1].like_ratio == 5 / 6  # the latest votes are 0 / 0: the earlier usable ones count
    assert 4 not in trailing                  # no documents: no row, the caller uses NO_TRAILING
