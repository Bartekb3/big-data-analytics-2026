"""Row building of the dashboard views (pure; no Streamlit, no MongoDB)."""

from datetime import datetime, timedelta, timezone

import pytest

from gametrend.common.history import FIVE_MIN, HOURLY, HistoryPoint
from gametrend.dashboard import views
from gametrend.dashboard.views import UNAVAILABLE, MatchedRow, TrendRow

NOW = datetime(2026, 11, 10, 12, tzinfo=timezone.utc)
M = timedelta(minutes=1)


# ---------------------------------------------------------------- formatting

def test_missing_values_are_unavailable_and_zero_is_shown():
    assert views.fmt_int(None) == views.fmt_pct(None) == views.fmt_float(None) == UNAVAILABLE
    assert views.fmt_ts(None) == views.fmt_date(None) == views.fmt_age(None) == UNAVAILABLE
    assert views.fmt_int(0) == "0" and views.fmt_pct(0.0) == "+0.0 %" and views.fmt_float(0.0) == "0.00"
    assert views.fmt_int(12345.6) == "12,346" and views.fmt_pct(-100) == "-100.0 %"


def test_fmt_age_units():
    assert views.fmt_age(timedelta(0)) == "0 min"
    assert views.fmt_age(timedelta(hours=3)) == "3.0 h"
    assert views.fmt_age(timedelta(days=3)) == "3.0 d"


# ---------------------------------------------------------------- freshness

def test_freshness_data_time_is_latest_platform_and_lags_behind_it():
    f = views.freshness({"roblox": NOW, "steam": NOW - 7 * M})
    assert f.data_now == NOW
    assert f.lag == {"roblox": timedelta(0), "steam": 7 * M}


def test_freshness_platform_without_data_is_missing_not_zero():
    f = views.freshness({"roblox": NOW, "steam": None})
    assert f.lag["steam"] is None and f.data_now == NOW
    assert views.freshness({"roblox": None, "steam": None}).data_now is None


# ---------------------------------------------------------------- trending now

def doc(gid, minutes_ago, players=100, **fields):
    seen = NOW - minutes_ago * M
    d = {"id": gid, "ts": seen - 2 * M, "observed_at": seen, **fields}
    if players is not None:
        d["players"] = players
    return d


def test_current_docs_takes_latest_with_players_inside_the_window():
    docs = [doc(1, 10, 50), doc(1, 2, None),            # newest has no players: the older one counts
            doc(2, 21, 70),                             # outside the 20 min window
            doc(3, 20, 80), doc(3, 15, 81),             # boundary included, newer wins
            doc(4, -1, 90)]                             # after data time
    current = views.current_docs(docs, NOW)
    assert {k: v["players"] for k, v in current.items()} == {1: 50, 3: 81}


def test_current_docs_without_data_time_is_empty():
    assert views.current_docs([doc(1, 1)], None) == {}


def row(gid, trend=None, g1=None, g3=None, g24=None, genre=None):
    return TrendRow(gid, f"g{gid}", genre, 10, trend, g1, g3, g24, None, NOW)


def test_rank_roblox_scored_first_then_growth_1h_missing_last_ties_by_id():
    rows = [row(1, g1=50), row(2, trend=1.5), row(3), row(4, trend=3.0), row(5, g1=80), row(6, trend=1.5),
            row(7, g1=-10)]
    assert [r.id for r in views.rank_roblox(rows)] == [4, 2, 6, 5, 1, 7, 3]


def test_rank_roblox_genre_filter_and_top():
    rows = [row(1, trend=1, genre="RPG"), row(2, trend=2, genre="Obby"), row(3, trend=3, genre="RPG")]
    assert [r.id for r in views.rank_roblox(rows, "RPG")] == [3, 1]
    assert [r.id for r in views.rank_roblox(rows, top=2)] == [3, 2]


def test_rank_steam_by_chosen_horizon_missing_last():
    rows = [row(1, g1=5, g24=1), row(2, g1=None, g24=9), row(3, g1=7)]
    assert [r.id for r in views.rank_steam(rows)] == [3, 1, 2]
    assert [r.id for r in views.rank_steam(rows, "growth_24h")] == [2, 1, 3]
    with pytest.raises(ValueError):
        views.rank_steam(rows, "growth_2h")


def test_trend_rows_join_games_and_keep_missing_fields_absent():
    current = {1: doc(1, 1, 0, trend_score=0.5, projection_3h=12.0), 2: doc(2, 1)}
    games = {1: {"name": "A", "genre_l1": "RPG"}}
    rows = {r.id: r for r in views.trend_rows(current, games)}
    assert (rows[1].name, rows[1].genre, rows[1].players, rows[1].trend_score) == ("A", "RPG", 0, 0.5)
    assert rows[2].name is None and rows[2].trend_score is None and rows[2].projection_3h is None


def test_trend_table_shows_unavailable_and_roblox_columns_only_for_roblox():
    r = TrendRow(1, None, None, None, None, None, None, None, None, None)
    t = views.trend_table([r], "roblox")[0]
    assert t["game"] == t["players"] == t["trend score"] == t["projection +3h"] == UNAVAILABLE
    assert "trend score" not in views.trend_table([r], "steam")[0]


def test_genre_options_sorted_without_missing():
    assert views.genre_options({1: {"genre_l1": "RPG"}, 2: {}, 3: {"genre_l1": "Obby"}, 4: {"genre_l1": "RPG"}}) \
        == ["Obby", "RPG"]


# ---------------------------------------------------------------- game details

def test_projection_point_three_hours_after_latest_bucket():
    assert views.projection_point({"ts": NOW, "projection_3h": 0.0}) == (NOW + timedelta(hours=3), 0.0)
    assert views.projection_point({"ts": NOW}) is None
    assert views.projection_point(None) is None


def p(minutes, players=1, updated=None, resolution=FIVE_MIN):
    return HistoryPoint(NOW + minutes * M, players, resolution, updated)


def test_update_markers_where_updated_changes_skipping_missing():
    u1, u2 = NOW - timedelta(days=3), NOW - timedelta(days=1)
    points = [p(-120, updated=u1, resolution=HOURLY), p(0, updated=u1), p(5), p(10, updated=u2), p(15, updated=u2)]
    assert views.update_markers(points) == [NOW + 10 * M]
    assert views.update_markers([p(0), p(5)]) == []


def test_history_range_ends_just_after_data_time():
    start, end = views.history_range(NOW, timedelta(hours=24))
    assert start == NOW - timedelta(hours=24) and NOW < end <= NOW + timedelta(seconds=1)


def test_last_with_players_skips_gaps():
    assert views.last_with_players([p(0, 5), p(5, None)]).players == 5
    assert views.last_with_players([p(0, None)]) is None


# ---------------------------------------------------------------- matched games and saturation

def match(rid, steam=111, conf=0.8, **fields):
    return {"steam_id": steam, "roblox_id": rid, "confidence": conf, "matched_at": NOW, "roblox_name": f"s{rid}",
            **fields}


def test_matched_rows_tracked_from_games_untracked_from_search_ordered_by_players():
    matches = [match(1), match(2, search_players=500), match(3, search_players=7), match(4), match(5)]
    games = {1: {"name": "One", "created": NOW}, 3: {"name": "Three"}, 5: {"name": "Five"}}
    latest = {1: {"players": 900, "growth_3h": 4.0, "ts": NOW}, 3: {"players": 0, "ts": NOW}}
    rows = views.matched_rows(matches, games, latest)
    assert [r.roblox_id for r in rows] == [1, 2, 3, 4, 5]
    one, two, three, four, five = rows
    assert (one.tracked, one.name, one.players, one.growth_3h, one.metrics_ts) == (True, "One", 900, 4.0, NOW)
    assert (two.tracked, two.name, two.players, two.growth_3h, two.matched_at) == (False, "s2", 500, None, NOW)
    assert three.players == 0 and three.name == "Three"     # tracked: games/game_metrics win over the search
    assert four.players is None and not four.tracked         # no search_players: missing, not zero
    assert five.tracked and five.players is None             # tracked without metrics


def test_matched_rows_one_row_per_roblox_id_and_exclude():
    rows = views.matched_rows([match(1), match(1), match(2)], {}, {}, exclude=2)
    assert [r.roblox_id for r in rows] == [1]


def test_matched_table_greys_untracked_reading():
    rows = views.matched_rows([match(2, search_players=5)], {}, {})
    t = views.matched_table(rows)[0]
    assert t["tracked"] is False and t["growth 3h"] == UNAVAILABLE and "single search reading" in t["metrics at"]


def mrow(rid, players, tracked=True):
    return MatchedRow(rid, tracked, "x", players, None, None, 0.9, None, None)


def test_saturation_counts_distinct_and_never_treats_missing_as_zero():
    sat = views.saturation([mrow(1, 100), mrow(2, None), mrow(3, 0, tracked=False), mrow(1, 100)])
    assert (sat.matched, sat.known_players, sat.without_players, sat.untracked) == (3, 100, 1, 1)


def test_saturation_without_matches_is_zero():
    assert views.saturation([]) == views.Saturation(0, 0, 0, 0)


def test_matches_grouped_and_steam_counterparts_of_roblox():
    matches = [match(1, steam=20), match(1, steam=10), match(2, steam=10)]
    assert sorted(views.matches_by_steam(matches)) == [10, 20]
    assert views.steam_ids_of(matches, 1) == [10, 20]
    assert views.steam_ids_of(matches, 9) == []


# ---------------------------------------------------------------- Steam opportunities

def steam_game(gid, days_ago, name="S"):
    return {"id": gid, "name": name, "released": NOW - timedelta(days=days_ago)}


def test_opportunities_are_recent_steam_games_by_growth_with_saturation():
    games = [steam_game(1, 10), steam_game(2, 91), steam_game(3, 1), {"id": 4, "name": "no date"}]
    latest = {1: {"players": 10, "growth_1h": 5.0}, 3: {"players": 20, "growth_1h": 9.0, "growth_24h": None}}
    by_steam = {1: [match(7, steam=1, search_players=30), match(8, steam=1)]}
    rows = views.opportunity_rows(games, latest, by_steam, {8: {"name": "Eight"}}, {8: {"players": 4}}, NOW)
    assert [r.steam_id for r in rows] == [3, 1]
    assert rows[1].saturation == views.Saturation(2, 34, 0, 1)
    assert rows[0].saturation == views.Saturation(0, 0, 0, 0)
    assert [r.steam_id for r in views.opportunity_rows(games, latest, {}, {}, {}, NOW, "growth_24h")] == [1, 3]


def test_opportunities_without_data_time_are_empty():
    assert views.opportunity_rows([steam_game(1, 1)], {}, {}, {}, {}, None) == []


# ---------------------------------------------------------------- model health

FEATURES = ["level", "level_24h"]


def coeffs(model, platform, source, trained_at, **fields):
    return {"model": model, "platform": platform, "source": source, "trained_at": trained_at,
            "coeffs": {"level": 1.0, "level_24h": 0.5, "intercept": 0.1},
            "preprocessing": {"features": FEATURES, "genre_levels": []}, **fields}


def test_model_rows_follow_the_selection_rule_and_keep_missing_evaluation():
    t1, t2 = NOW - timedelta(days=2), NOW - timedelta(days=1)
    docs = [coeffs("projection_3h", "roblox", "bootstrap", t2, r2=0.9),
            coeffs("projection_3h", "roblox", "retrain", t1),
            coeffs("projection_3h", "steam", "bootstrap", t1, n_eval=0)]
    rows = {(r.model, r.platform): r for r in views.model_rows(docs)}
    assert (rows["projection_3h", "roblox"].source, rows["projection_3h", "roblox"].trained_at) == ("retrain", t1)
    assert rows["projection_3h", "roblox"].r2 is None
    assert rows["projection_3h", "steam"].n_eval == 0
    assert rows["expected_players", "roblox"].source is None and rows["expected_players", "roblox"].status == "none"


def test_model_rows_invalid_model_counts_as_none():
    bad = coeffs("projection_3h", "steam", "retrain", NOW)
    bad["coeffs"] = {"level": 1.0, "intercept": 0.0}
    row = {(r.model, r.platform): r for r in views.model_rows([bad])}["projection_3h", "steam"]
    assert row.source is None and row.status.startswith("invalid")


def health(platform, source, evaluated_at, **fields):
    return {"platform": platform, "source": source, "evaluated_at": evaluated_at, "mae_model": 1.0, **fields}


def test_health_rows_latest_per_platform_and_source_marking_the_model_in_use():
    t1, t2 = NOW - timedelta(days=2), NOW - timedelta(days=1)
    models = views.model_rows([coeffs("projection_3h", "roblox", "retrain", t2),
                               coeffs("projection_3h", "steam", "bootstrap", t1)])
    docs = [health("roblox", "bootstrap", t1), health("roblox", "retrain", t1), health("roblox", "retrain", t2),
            health("steam", "bootstrap", t1)]
    rows = views.health_rows(docs, models)
    assert [(r.platform, r.source, r.evaluated_at, r.in_use) for r in rows] == [
        ("roblox", "retrain", t2, True), ("roblox", "bootstrap", t1, False), ("steam", "bootstrap", t1, True)]
    assert rows[0].mae_now is None


def test_health_rows_empty_and_table_unavailable():
    assert views.health_rows([], []) == []
    row = views.health_rows([{"platform": "steam", "source": "bootstrap", "evaluated_at": NOW}], [])[0]
    t = views.health_table([row], None)[0]
    assert t["MAE model"] == t["age (data time)"] == t["n"] == UNAVAILABLE and t["in use"] == "no"


def test_model_table_age_against_data_time():
    rows = views.model_rows([coeffs("projection_3h", "steam", "bootstrap", NOW - timedelta(days=2))])
    t = {(r["model"], r["platform"]): r for r in views.model_table(rows, NOW)}
    assert t["projection_3h", "steam"]["age (data time)"] == "2.0 d"
    assert t["expected_players", "roblox"]["age (data time)"] == UNAVAILABLE
