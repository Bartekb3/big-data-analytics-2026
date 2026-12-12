"""Fast backfill (gametrend.demo.backfill): equal to speed on the same events, window size not changing the
result, the trend score context, the memory bounds."""

import json
from datetime import timedelta

import pytest

from gametrend.common.features import HourlyHistory, HourlyPoint, expected_players_features, predict, trend_score
from gametrend.common.kafka_contract import TOPIC
from gametrend.common.metrics import hour_start
from gametrend.demo.backfill import HISTORY_KEEP, Backfill, typed_events
from gametrend.demo.run import window_ops
from gametrend.ml.dataset import build
from gametrend.speed.microbatch import process_batch
from gametrend.speed.models import select_models
from gametrend.speed.parse import MetaEvent, PlayerEvent, VotesEvent
from gametrend.speed.writes import GAME_METRICS
from tests.ml.helpers import T0, by_hour, synthetic_archive
from tests.speed.helpers import FakeStore, model_doc

HOURS = 30
PROJECTION = [model_doc(coeffs={"level": 0.8, "level_24h": -0.3, "level_21h": 0.5, "target_hour_3": 0.1}),
              model_doc(platform="steam", coeffs={"level": 0.9, "level_24h": -0.7, "level_21h": 0.8})]
EXPECTED = model_doc(model="expected_players", coeffs={"trailing_level": 1.0, "weekend": 0.4, "genre_RPG": 0.1,
                                                       "age_days": 0.0001, "like_ratio": 0.2, "hour_5": 0.05},
                     genre_levels=["Action", "RPG"])


@pytest.fixture(scope="module")
def archive():
    return synthetic_archive(hours=HOURS)


def windows_of(records, window_hours):
    """(hours, hourly rows, events) per window, as run.run_backfill gets them from ml.dataset.build."""
    out, pending = [], []
    build(by_hour(records), T0, T0 + timedelta(hours=HOURS - 1), window_hours,
          lambda hourly, _buckets: pending.append(hourly),
          on_events=lambda hours, events: out.append((hours, pending.pop(), events)))
    return out


def backfill(records, models, window_hours):
    state = Backfill(select_models(models))
    return state, [state.window(h, rows, ev) for h, rows, ev in windows_of(records, window_hours)]


def op_keys(ops):
    return sorted(repr(op) for op in ops)


def metric_ops(results):
    return op_keys(op for r in results for op in window_ops(r)[GAME_METRICS])


# ------------------------------------------------------------------ equal to speed


def test_game_metrics_equal_speed_processing_the_same_events(archive):
    _, results = backfill(archive, PROJECTION, window_hours=1)
    events = [e for _, _, evs in windows_of(archive, 1) for e in evs]
    records = [(TOPIC[platform], json.dumps(event)) for platform, event in events]
    store = FakeStore(models=PROJECTION)
    process_batch(0, records, store)  # one micro-batch over everything, empty history
    assert metric_ops(results) == op_keys(store.written[GAME_METRICS])
    assert any("projection_3h" in repr(op) for op in store.written[GAME_METRICS])  # references 24 h back exist
    assert any("growth_24h" in repr(op) for op in store.written[GAME_METRICS])


def test_window_size_does_not_change_the_documents(archive):
    models = PROJECTION + [EXPECTED]
    _, one = backfill(archive, models, window_hours=1)
    _, six = backfill(archive, models, window_hours=6)
    assert metric_ops(one) == metric_ops(six)
    rows = lambda results: sorted((r["platform"], r["id"], r["hour_ts"], repr(r)) for w in results for r in w.hourly)  # noqa: E731
    assert rows(one) == rows(six)
    last_meta = lambda results: {(m.platform, m.id): m for r in results for m in r.metas}  # noqa: E731
    assert last_meta(one) == last_meta(six)


# ------------------------------------------------------------------ trend score


def test_trend_score_uses_the_games_values_and_the_hourly_rows_before_the_hour(archive):
    _, results = backfill(archive, PROJECTION + [EXPECTED], window_hours=1)
    hourly = [r for w in results for r in w.hourly if r["platform"] == "roblox"]
    scored = [u for w in results for u in w.updates if "trend_score" in u.scores]
    assert scored, "the last hours have 24 hours of history"
    model = select_models([EXPECTED]).get("expected_players", "roblox")
    for u in scored[:: max(1, len(scored) // 20)]:
        hour = hour_start(u.bucket)
        points = [HourlyPoint(r["hour_ts"], r.get("players"), r.get("up"), r.get("down"))
                  for r in hourly if r["id"] == u.event.id and r["hour_ts"] < hour]
        created = T0.replace(year=2020, month=1, day=1, hour=0)  # tests/ml/helpers.roblox_item
        f = expected_players_features(u.bucket, created, "RPG", model.genre_levels, HourlyHistory(points).trailing(hour))
        assert u.scores["trend_score"] == pytest.approx(trend_score(u.event.players, predict(model.coeffs, f)))
    assert all(u.bucket - T0 >= timedelta(hours=24) for u in scored)  # cold start before 24 hourly documents


def test_no_expected_model_gives_no_trend_score_and_reads_no_trailing(archive):
    state, results = backfill(archive[:400], PROJECTION, window_hours=2)
    assert not any("trend_score" in u.scores for w in results for u in w.updates)
    assert state._trailing({("roblox", 101): []}) == {}


# ------------------------------------------------------------------ state and inputs


def test_history_and_hourly_points_stay_bounded(archive):
    state, results = backfill(archive, PROJECTION + [EXPECTED], window_hours=1)
    end = results[-1].hours[-1] + timedelta(hours=1)
    assert all(o.bucket >= end - HISTORY_KEEP for obs in state.history.values() for o in obs)
    assert all(p.hour_ts >= results[-1].hours[0] - timedelta(days=7) for pts in state.hourly.values() for p in pts)


def test_windows_must_follow_each_other():
    state = Backfill(select_models([]))
    state.window([T0], [], [])
    with pytest.raises(ValueError, match="does not follow"):
        state.window([T0], [], [])
    with pytest.raises(ValueError, match="at least one hour"):
        state.window([], [], [])


def test_games_keep_the_latest_metadata_per_game():
    state = Backfill(select_models([]))
    meta = lambda ts, genre: ("roblox", {"kind": "meta", "ts": ts, "id": 5, "name": "G", "genre_l1": genre,  # noqa: E731
                                         "created": "2020-01-01T00:00:00.000Z"})
    state.window([T0], [], [meta("2026-11-06T20:10:00.000Z", "RPG"), meta("2026-11-06T20:05:00.000Z", "Sim")])
    state.window([T0 + timedelta(hours=1)], [], [meta("2026-11-06T20:59:00.000Z", "Obby")])  # newer
    assert state.games[5][1]["genre_l1"] == "Obby"
    state.window([T0 + timedelta(hours=2)], [], [meta("2026-11-06T20:00:00.000Z", "Old")])  # an older replay
    assert state.games[5][1]["genre_l1"] == "Obby"


def test_typed_events_skip_sort():
    events = [("roblox", {"kind": "game", "ts": "2026-11-06T20:00:00.000Z", "id": 1, "playing": 3, "visits": 9,
                          "favorites": 1, "updated": "2026-11-01T00:00:00.000Z"}),
              ("roblox", {"kind": "votes", "ts": "2026-11-06T20:00:00.000Z", "id": 1, "up": 2, "down": 1}),
              ("steam", {"kind": "players", "ts": "2026-11-06T20:00:00.000Z", "id": 730, "players": 5}),
              ("steam", {"kind": "meta", "ts": "2026-11-06T20:00:00.000Z", "id": 730, "name": "CS"}),
              ("roblox", {"kind": "sort", "ts": "2026-11-06T20:00:00.000Z", "id": 1, "country": "us",
                          "sort": "top", "rank": 1})]
    players, votes, metas = typed_events(events)
    assert [type(e) for e in players + votes + metas] == [PlayerEvent, PlayerEvent, VotesEvent, MetaEvent]
