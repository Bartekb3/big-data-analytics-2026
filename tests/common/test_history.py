"""History read (per-hour choice of 5-minute or hourly data) and data time, against an in-memory fake (no MongoDB)."""

from datetime import datetime, timedelta, timezone

import pytest

from gametrend.common.history import (FIVE_MIN, GAME_METRICS, GAME_METRICS_HOURLY, HOURLY, HistoryPoint,
                                      choose_per_hour, latest_observed_at, read_metrics)

H = datetime(2026, 11, 10, 12, tzinfo=timezone.utc)
M = timedelta(minutes=1)


def five(minutes, players=None, updated=None, **extra):
    d = {"ts": H + minutes * M, **extra}
    if players is not None:
        d["players"] = players
    if updated is not None:
        d["updated"] = updated
    return d


def hourly(hours, players=None, updated=None):
    d = {"hour_ts": H + timedelta(hours=hours)}
    if players is not None:
        d["players"] = players
    if updated is not None:
        d["updated"] = updated
    return d


def test_hour_with_five_minute_documents_ignores_its_hourly_document():
    points = choose_per_hour([five(0, 10), five(5, 12)], [hourly(0, 99)])
    assert points == [HistoryPoint(H, 10, FIVE_MIN), HistoryPoint(H + 5 * M, 12, FIVE_MIN)]


def test_hour_without_five_minute_documents_uses_the_hourly_document():
    points = choose_per_hour([five(65, 20)], [hourly(-1, 7), hourly(0, 8), hourly(1, 99)])
    assert points == [HistoryPoint(H - timedelta(hours=1), 7, HOURLY), HistoryPoint(H, 8, HOURLY),
                      HistoryPoint(H + 65 * M, 20, FIVE_MIN)]


def test_five_minute_documents_without_players_still_win_the_hour_and_leave_a_gap():
    points = choose_per_hour([five(10)], [hourly(0, 50)])
    assert points == [HistoryPoint(H + 10 * M, None, FIVE_MIN)]


def test_zero_players_kept_and_missing_players_is_none():
    points = choose_per_hour([five(0, 0)], [hourly(1)])
    assert [p.players for p in points] == [0, None]


def test_updated_carried_from_both_resolutions():
    u1, u2 = H - timedelta(days=2), H - timedelta(days=1)
    points = choose_per_hour([five(60, 5, updated=u2)], [hourly(0, 4, updated=u1)])
    assert [(p.updated, p.resolution) for p in points] == [(u1, HOURLY), (u2, FIVE_MIN)]


def test_result_sorted_from_unsorted_input_and_empty_input():
    points = choose_per_hour([five(5, 2), five(0, 1)], [hourly(2, 3), hourly(-2, 0)])
    assert [p.ts for p in points] == sorted(p.ts for p in points)
    assert choose_per_hour([], []) == []


def test_naive_datetimes_rejected():
    with pytest.raises(ValueError):
        choose_per_hour([{"ts": datetime(2026, 11, 10, 12), "players": 1}], [])
    with pytest.raises(ValueError):
        choose_per_hour([five(0, 1, updated=datetime(2026, 1, 1))], [])


class FakeCollection:
    def __init__(self, docs=()):
        self.docs = list(docs)
        self.queries = []

    @staticmethod
    def _match(d, flt):
        for k, cond in flt.items():
            if isinstance(cond, dict):
                if "$gte" in cond and not (k in d and d[k] >= cond["$gte"]):
                    return False
                if "$lt" in cond and not (k in d and d[k] < cond["$lt"]):
                    return False
            elif d.get(k) != cond:
                return False
        return True

    def find(self, flt, projection=None, sort=None):
        self.queries.append(flt)
        found = [d for d in self.docs if self._match(d, flt)]
        if sort:
            found.sort(key=lambda d: d[sort[0][0]], reverse=sort[0][1] < 0)
        return found

    def find_one(self, flt, projection=None, sort=None):
        found = self.find(flt, projection, sort)
        return found[0] if found else None


def test_read_metrics_reads_one_game_in_the_half_open_range():
    key = {"platform": "roblox", "id": 1}
    db = {GAME_METRICS: FakeCollection([{**key, **five(60, 5)}, {**key, **five(120, 6)},
                                        {"platform": "roblox", "id": 2, **five(60, 99)},
                                        {"platform": "steam", "id": 1, **five(60, 98)}]),
          GAME_METRICS_HOURLY: FakeCollection([{**key, **hourly(-1, 3)}, {**key, **hourly(0, 4)},
                                               {**key, **hourly(1, 97)}])}
    points = read_metrics(db, "roblox", 1, H, H + timedelta(hours=2))
    assert points == [HistoryPoint(H, 4, HOURLY), HistoryPoint(H + 60 * M, 5, FIVE_MIN)]


def test_read_metrics_rejects_naive_range():
    with pytest.raises(ValueError):
        read_metrics({}, "roblox", 1, datetime(2026, 11, 10), H)


def test_latest_observed_at_skips_latest_bucket_without_observed_at():
    db = {GAME_METRICS: FakeCollection([
        {"platform": "roblox", "ts": H, "observed_at": H + 2 * M},
        {"platform": "roblox", "ts": H + 5 * M},  # votes first: no observed_at
        {"platform": "roblox", "ts": H - timedelta(hours=1), "observed_at": H - timedelta(hours=1)},
        {"platform": "steam", "ts": H + 30 * M, "observed_at": H + 33 * M},
    ])}
    assert latest_observed_at(db, "roblox") == H + 2 * M
    assert latest_observed_at(db, "steam") == H + 33 * M


def test_latest_observed_at_looks_back_only_ten_minutes():
    db = {GAME_METRICS: FakeCollection([{"platform": "roblox", "ts": H, "observed_at": H + M},
                                        {"platform": "roblox", "ts": H + 15 * M}])}
    assert latest_observed_at(db, "roblox") is None


def test_latest_observed_at_without_data():
    assert latest_observed_at({GAME_METRICS: FakeCollection()}, "steam") is None
