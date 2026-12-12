import itertools
import math
from datetime import datetime, timezone

import pytest

from gametrend.speed.microbatch import format_report, history_filters, process_batch
from gametrend.speed.scoring import reduce_players
from gametrend.speed.writes import GAME_METRICS, GAMES

from .helpers import RT, ST, FakeStore, doc, game_json, hourly_row, model_doc, pe, steam_json, t, votes_json


def fake_timer():
    ticks = itertools.count()
    return lambda: next(ticks) * 0.01  # 10 ms per call


def test_one_query_per_platform():
    reduced = reduce_players([pe(t("12:01"), gid=1), pe(t("12:01"), gid=2), pe(t("12:01"), platform="steam")])
    filters = history_filters(reduced)
    assert [f["platform"] for f in filters] == ["roblox", "steam"]
    assert [int(i) for i in filters[0]["id"]["$in"]] == [1, 2]


def test_process_batch_end_to_end_with_a_fake_store():
    records = [
        (RT, game_json(1, t("13:01"), playing=150, visits=1000)),
        (RT, game_json(1, t("13:03"), playing=160, visits=1010)),  # same bucket, newer: wins
        (RT, game_json(1, t("13:06"), playing=170, visits=1030)),
        (RT, votes_json(1, t("13:02"), 10, 1)),
        (RT, '{"kind": "meta", "ts": "2026-11-06T13:00:00.000Z", "id": 1, "name": "A"}'),
        (RT, '{"kind": "sort", "ts": "2026-11-06T13:00:00.000Z", "id": 1, "country": "us", "sort": "s", '
             '"rank": 1, "playing": 9}'),
        (ST, steam_json(730, t("13:01"), 50)),
        (RT, "broken"),
    ]
    store = FakeStore(docs=[doc(t("12:03"), players=100, visits=900), doc(t("12:58"), players=140, visits=990),
                            doc(t("12:01"), players=25, platform="steam", gid=730)])
    report = process_batch(4, records, store, timer=fake_timer())

    ops = store.written[GAME_METRICS]
    sets = [op._doc["$set"] for op in ops]
    roblox = [s for s in sets if "visits" in s]
    assert [(s["players"], s.get("new_visits"), s.get("growth_1h")) for s in roblox] == [(160, 20, 60.0),
                                                                                         (170, 20, 70.0)]
    steam = [s for s in sets if "visits" not in s and "players" in s]
    assert steam == [{"observed_at": t("13:01"), "players": 50, "growth_1h": 100.0}]
    assert any("up" in s for s in sets)
    assert len(store.written[GAMES]) == 1

    assert report.counts == {"game": 3, "votes": 1, "meta": 1, "sort": 1, "players": 1, "invalid": 1}
    assert report.games == 2 and report.history_docs == 3
    assert len(store.filters) == 2
    # no model in model_coeffs: no scores, the scores of an older observation are removed
    assert all("trend_score" not in s and "projection_3h" not in s for s in sets)
    assert all({"trend_score", "projection_3h"} <= set(op._doc["$unset"]) for op in ops if "visits" in op._doc["$set"])
    assert store.calls[0] == "models" and "games" not in store.calls and "hourly" not in store.calls


def test_empty_batch():
    store = FakeStore()
    report = process_batch(0, [], store, timer=fake_timer())
    assert store.filters == [] and store.written == {GAME_METRICS: [], GAMES: []}
    assert report.games == 0


def test_report_line():
    store = FakeStore(write_result={"matched": 1, "modified": 1, "upserted": 2, "rejected": 3})
    report = process_batch(9, [(ST, steam_json(730, t("13:01"), 50))], store, timer=fake_timer())
    line = format_report(report)
    assert line.startswith("batch 9: events game=0 players=1 votes=0 meta=0 sort=0 invalid=0; games 1; models "
                           "expected_players/roblox=none, projection_3h/roblox=none, projection_3h/steam=none; ")
    assert "rejected (older or already written)=3" in line
    for part in ("read ", "compute ", "write ", "total "):
        assert part in line
    assert report.read_ms > 0 and report.write_ms > 0 and report.total_ms >= report.read_ms + report.write_ms


CREATED = datetime(2026, 1, 1, tzinfo=timezone.utc)
MODELS = [
    model_doc(model="expected_players", coeffs={"age_days": 0.001, "trailing_level": 1.0}, genre_levels=["A"]),
    model_doc(model="expected_players", source="bootstrap", trained_at=t("00:00", day=9), coeffs={"age_days": 9.0}),
    model_doc(coeffs={"level": 1.0}),
    model_doc(platform="steam", source="bootstrap", coeffs={"level": 1.0, "level_24h": 1.0}),
]


def _scored_batch(models=MODELS):
    records = [(RT, game_json(1, t("12:04"), playing=120, visits=1000)),
               (RT, game_json(2, t("12:04"), playing=30, visits=50)),
               (ST, steam_json(730, t("12:04"), 400))]
    history = [doc(t("11:02"), players=110, visits=900), doc(t("10:02"), players=100, visits=800),
               doc(t("11:02"), players=300, platform="steam", gid=730),
               doc(t("10:02"), players=200, platform="steam", gid=730)]
    # projection references: 24 h and 21 h before the 12:00 bucket
    history += [doc(t("12:02", day=5), players=90), doc(t("15:02", day=5), players=95),
                doc(t("12:02", day=5), players=350, platform="steam", gid=730),
                doc(t("15:02", day=5), players=380, platform="steam", gid=730)]
    games = [{"id": 1, "created": CREATED, "genre_l1": "A"}]
    rows = [hourly_row(1, t("12:00"), 24, 24 * math.log1p(99), up=9, down=1, vote_at=t("11:00")),
            hourly_row(2, t("12:00"), 23, 23.0)]  # game 2: cold start
    store = FakeStore(docs=history, models=models, games=games, hourly_rows=rows)
    report = process_batch(1, records, store, timer=fake_timer())
    sets = {(op._filter["platform"], int(op._filter["id"])): op._doc["$set"] for op in store.written[GAME_METRICS]}
    return store, report, sets


def test_scores_are_written_with_the_player_group():
    store, report, sets = _scored_batch()
    # trend score: chosen model is the retrain one (the later bootstrap loses); game 1 has everything
    assert sets[("roblox", 1)]["trend_score"] > 0
    assert sets[("roblox", 1)]["projection_3h"] == pytest.approx(120.0)  # level coefficient 1, intercept 0: expm1(log1p(120))
    assert "trend_score" not in sets[("roblox", 2)]        # cold start
    assert "projection_3h" not in sets[("roblox", 2)]      # no history: no references
    assert "projection_3h" in sets[("steam", 730)] and "trend_score" not in sets[("steam", 730)]
    assert report.models[("expected_players", "roblox")].startswith("retrain")
    assert report.games_docs == 1 and report.hourly_rows == 2


def test_one_models_read_one_games_find_and_one_aggregation_per_micro_batch():
    store, _, _ = _scored_batch()
    assert store.calls == ["models", "history", "history", "games", "hourly"]
    assert [int(i) for i in store.games_filters[0]["id"]["$in"]] == [1, 2]  # Roblox games only
    assert [int(i) for i in store.pipelines[0][0]["$match"]["id"]["$in"]] == [1, 2]


def test_without_an_expected_players_model_games_and_hourly_are_not_read():
    models = [m for m in MODELS if m["model"] != "expected_players"]
    store, _, sets = _scored_batch(models)
    assert "games" not in store.calls and "hourly" not in store.calls
    assert "trend_score" not in sets[("roblox", 1)] and "projection_3h" in sets[("roblox", 1)]


def test_an_invalid_model_gives_no_field_and_a_warning_reason():
    broken = model_doc(platform="steam", coeffs={"level": 1.0})
    broken["preprocessing"]["features"].append("level_24h")  # level_24h without a coefficient
    store, report, sets = _scored_batch(MODELS + [broken])  # the retrain wins over the bootstrap, and is broken
    assert "projection_3h" not in sets[("steam", 730)]
    assert len(report.invalid_models) == 1 and "projection_3h/steam" in report.invalid_models[0]
    assert "projection_3h/steam=invalid (retrain" in format_report(report)
