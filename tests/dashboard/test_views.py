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


def test_data_time_moved_at_keeps_the_instant_while_data_time_stands():
    assert views.data_time_moved_at(None, None, NOW, 100.0) == 100.0       # first refresh
    assert views.data_time_moved_at(NOW, 100.0, NOW, 250.0) == 100.0       # unchanged
    assert views.data_time_moved_at(NOW, 100.0, NOW + M, 250.0) == 250.0   # moved
    assert views.data_time_moved_at(NOW, 100.0, None, 250.0) == 250.0      # lost: is_stale says so


def test_is_stale_after_the_configured_wall_time_or_without_data():
    limit = views.config.STALE_AFTER_S
    assert not views.is_stale(NOW, 0.0, limit - 1) and views.is_stale(NOW, 0.0, limit)
    assert views.is_stale(None, 0.0, 0.0)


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


def test_filter_rows_by_genre_and_players_range_keeping_unknown_only_for_the_whole_range():
    rows = [row(1, genre="RPG"), row(2, genre="Obby"), TrendRow(3, "g3", "RPG", None, None, None, None, None, None, NOW),
            TrendRow(4, "g4", "RPG", 5000, None, None, None, None, None, NOW),
            TrendRow(5, "g5", "RPG", 0, None, None, None, None, None, NOW)]          # players of row(): 10
    assert [r.id for r in views.filter_rows(rows)] == [1, 2, 3, 4, 5]
    assert [r.id for r in views.filter_rows(rows, "RPG")] == [1, 3, 4, 5]
    assert [r.id for r in views.filter_rows(rows, None, 10, 5000)] == [1, 2, 4]        # bounds included
    assert [r.id for r in views.filter_rows(rows, "RPG", 0, 100)] == [1, 5]             # zero is a count
    assert [r.id for r in views.filter_rows(rows, None, 100)] == [4]                    # no upper limit
    with pytest.raises(ValueError):
        views.filter_rows(rows, None, 100, 10)


def test_trend_summary_follows_the_filters():
    rows = [row(1, trend=5.0, genre="Obby"), row(2, trend=2.0, g1=9, genre="RPG")]
    assert views.trend_summary(views.filter_rows(rows, "RPG")).top_trend.id == 2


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


def test_trend_table_keeps_raw_values_missing_as_none_and_roblox_columns_only_for_roblox():
    r = TrendRow(1, None, None, None, None, None, None, None, None, None)
    t = views.trend_table([r], "roblox")[0]
    assert t["game"] is t["players"] is t["trend score"] is t["projection +3h"] is None
    assert "#" not in t and t["details"] == views.OPEN
    zero = TrendRow(2, "Z", "RPG", 0, 0.0, 0.0, 1.5, -2.0, 0.0, NOW)
    tz = views.trend_table([zero], "roblox")[0]
    assert (tz["players"], tz["trend score"], tz["growth 1h"], tz["growth 24h"]) == (0, 0.0, 0.0, -2.0)
    assert "trend score" not in views.trend_table([r], "steam")[0]


def test_trend_summary_counts_every_game_and_never_counts_missing_players_as_zero():
    rows = [row(1, trend=1.2, g1=5), row(2, trend=3.0, g1=-1), row(3, g1=40),
            TrendRow(4, "g4", None, None, None, None, None, None, None, NOW)]
    s = views.trend_summary(rows)
    assert (s.games, s.known_players, s.without_players) == (4, 30, 1)
    assert s.top_trend.id == 2 and s.top_growth.id == 3
    empty = views.trend_summary([])
    assert empty.games == 0 and empty.top_trend is None and empty.top_growth is None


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
    (m,) = views.update_markers(points)
    assert (m.ts, m.updated) == (NOW + 10 * M, u2) and m.players == points[3].players
    assert views.update_markers([p(0), p(5)]) == []
    assert views.fmt_update(datetime(2026, 11, 7, 14, 5, tzinfo=timezone.utc)) == "Game updated 7 Nov 2026 14:05 UTC"


def test_history_range_ends_just_after_data_time():
    start, end = views.history_range(NOW, timedelta(hours=24))
    assert start == NOW - timedelta(hours=24) and NOW < end <= NOW + timedelta(seconds=1)


def test_last_with_players_skips_gaps():
    assert views.last_with_players([p(0, 5), p(5, None)]).players == 5
    assert views.last_with_players([p(0, None)]) is None


def test_chart_rows_join_projection_to_the_last_point_with_players_only():
    points = [p(0, 5), p(5, 7), p(10, None)]
    proj = (NOW + timedelta(hours=3, minutes=5), 9.0)
    rows = views.chart_rows(points, proj)
    assert [r["players"] for r in rows] == [5, 7, None, None]
    assert [r["projection"] for r in rows] == [None, 7, None, 9.0]
    assert rows[-1]["time"] == proj[0]
    assert [r["projection"] for r in views.chart_rows(points, None)] == [None, None, None]
    assert views.chart_rows([p(0, None)], proj) == [{"time": NOW, "players": None, "projection": None}]


def test_game_options_list_both_platforms_by_name_and_fall_back_to_id():
    opts = views.game_options({"roblox": {1: {"name": " beta"}, 2: {"name": "  "}}, "steam": {7: {"name": "Alpha"}}})
    assert [(o.platform, o.id, o.label) for o in opts] == [
        ("steam", 7, "Alpha (steam)"), ("roblox", 1, "beta (roblox)"), ("roblox", 2, "roblox 2 (roblox)")]


def test_store_url_only_for_steam():
    assert views.store_url("steam", 730) == "https://store.steampowered.com/app/730"
    assert views.store_url("roblox", 1) is None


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


def test_matched_table_marks_untracked_reading_without_details():
    rows = views.matched_rows([match(2, search_players=5)], {}, {})
    t = views.matched_table(rows)[0]
    assert t["source"] == [views.SEARCH_ONLY] and t["details"] == views.NO_DETAILS
    assert t["growth 3h"] is None and t["created"] is None and "single search reading" in t["metrics at"]
    assert t["players"] == 5


def test_matched_table_tracked_row_keeps_raw_values():
    rows = views.matched_rows([match(1, conf=0.75)], {1: {"name": "One", "created": NOW}},
                              {1: {"players": 0, "growth_3h": -3.0, "ts": NOW}})
    t = views.matched_table(rows)[0]
    assert (t["source"], t["players"], t["growth 3h"], t["confidence"], t["details"]) == (
        [views.TRACKED], 0, -3.0, 0.75, views.OPEN)
    assert t["created"] == "2026-11-10"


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


def test_opportunity_table_raw_values_and_summary():
    games = [steam_game(1, 10), steam_game(3, 1)]
    latest = {1: {"players": 10, "growth_1h": 5.0}}
    rows = views.opportunity_rows(games, latest, {1: [match(7, steam=1, search_players=30)]}, {}, {}, NOW)
    table = views.opportunity_table(rows)
    assert [r["players"] for r in table] == [10, None]
    assert [r["matched games"] for r in table] == [1, 0] and table[0]["their players (known)"] == 30
    assert table[1]["growth 1h"] is None and table[0]["details"] == views.OPEN
    assert [r["tracked match"] for r in table] == ["no", "no"]            # match 7 is known only from the search
    tracked = views.OpportunityRow(5, "T", NOW, None, None, None, None, views.Saturation(3, 0, 3, 2))
    assert views.opportunity_table([tracked])[0]["tracked match"] == "yes"
    assert views.opportunity_summary(rows) == views.OpportunitySummary(2, 1, 1)
    assert views.opportunity_summary([]) == views.OpportunitySummary(0, 0, 0)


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
    assert rows[0].score("mae", "model") == 1.0 and rows[0].score("mae", "now") is None


def test_health_table_one_row_per_predictor_with_all_scores():
    doc = health("steam", "bootstrap", NOW, mae_now=2.0, mae_yesterday=3.0, rmse_model=1.5, rmse_now=2.5,
                 rmse_yesterday=3.5, r2_model=0.9, r2_now=0.8, n=10)
    rows = views.health_rows([doc], [])
    t = views.health_table(rows)
    assert [r["in use"] for r in t] == ["no", views.BASELINE, views.BASELINE]
    assert [(r["predictor"], r["MAE"], r["RMSE"], r["R2"]) for r in t] == [
        ("model", 1.0, 1.5, 0.9), ("same as now", 2.0, 2.5, 0.8), ("same time yesterday", 3.0, 3.5, None)]
    assert {r["n"] for r in t} == {10}


def test_health_rows_empty_and_table_unavailable():
    assert views.health_rows([], []) == []
    row = views.health_rows([{"platform": "steam", "source": "bootstrap", "evaluated_at": NOW}], [])[0]
    t = views.health_table([row])[0]
    assert t["MAE"] is None and t["n"] is None and t["in use"] == "no"
    assert t["evaluated on"] == views.fmt_day(NOW - timedelta(days=1))   # evaluated_at is the end of that day


def test_model_table_shows_source_training_days_and_evaluation_day():
    end = datetime(2026, 11, 11, tzinfo=timezone.utc)
    rows = views.model_rows([coeffs("projection_3h", "steam", "bootstrap", end,
                                    train_from=datetime(2026, 11, 5, tzinfo=timezone.utc),
                                    train_to=datetime(2026, 11, 9, tzinfo=timezone.utc))])
    t = {(r["model"], r["platform"]): r for r in views.model_table(rows)}
    assert t["projection_3h", "steam"]["in use"] == "bootstrap"
    assert t["projection_3h", "steam"]["trained on"] == "5 Nov 2026 – 9 Nov 2026"
    assert t["projection_3h", "steam"]["evaluated on"] == "10 Nov 2026"
    assert t["expected_players", "roblox"]["in use"] == "none"
    assert t["expected_players", "roblox"]["trained on"] == t["expected_players", "roblox"]["evaluated on"] == UNAVAILABLE
    assert t["expected_players", "roblox"]["r2"] == UNAVAILABLE            # no model at all: missing
    assert t["projection_3h", "steam"]["r2"] == t["projection_3h", "steam"]["n eval"] == UNAVAILABLE  # no health


def test_model_table_projection_metrics_from_its_evaluation_in_use():
    t_ = NOW - timedelta(days=1)
    models = views.model_rows([coeffs("projection_3h", "steam", "bootstrap", t_)])
    health_rows = views.health_rows([health("steam", "bootstrap", t_, rmse_model=12.34, r2_model=0.9123, n=500)],
                                    models)
    t = {(r["model"], r["platform"]): r for r in views.model_table(models, health_rows)}
    assert (t["projection_3h", "steam"]["r2"], t["projection_3h", "steam"]["rmse (players)"],
            t["projection_3h", "steam"]["mae (players)"], t["projection_3h", "steam"]["n eval"]) == ("0.912", "12.3", "1.0", "500")


def test_model_table_formats_expected_players_evaluation():
    rows = [views.ModelRow("expected_players", "roblox", "bootstrap", "bootstrap", NOW + timedelta(days=2),
                           0.9563, 8313.17, 36333, mae=1234.56)]
    t = {(r["model"], r["platform"]): r for r in views.model_table(rows)}["expected_players", "roblox"]
    assert (t["r2"], t["rmse (players)"], t["mae (players)"], t["n eval"]) == ("0.956", "8313.2", "1234.6", "36,333")


def test_fmt_day_range_single_day_and_missing():
    d = datetime(2026, 11, 7, tzinfo=timezone.utc)
    assert views.fmt_day_range(d, d) == "7 Nov 2026"
    assert views.fmt_day_range(None, d) == UNAVAILABLE


def test_filter_rows_works_on_opportunity_rows_by_players():
    sat = views.Saturation(0, 0, 0, 0)
    rows = [views.OpportunityRow(i, f"g{i}", NOW, p, None, None, None, sat) for i, p in enumerate([5, 500, None])]
    assert [r.steam_id for r in views.filter_rows(rows, low=100, high=1_000)] == [1]
    assert len(views.filter_rows(rows)) == 3                       # whole range keeps the unknown count


def test_trend_tiles_keep_missing_values_and_name_the_leaders():
    a = TrendRow(1, "A", "RPG", 100, 2.5, 10.0, None, None, None, NOW)
    b = TrendRow(2, None, "RPG", None, None, 30.0, None, None, None, NOW)
    tiles = {t["id"]: t for t in views.trend_tiles(views.trend_summary([a, b]), "roblox", 30)}
    assert (tiles["games"]["value"], tiles["players"]["value"]) == (2, 100)
    assert "1 games without player data" in tiles["players"]["help"]
    assert (tiles["top_trend"]["text"], tiles["top_trend"]["value"]) == ("A", 2.5)
    assert (tiles["top_growth"]["text"], tiles["top_growth"]["value"]) == (None, 30.0)   # leader without a name
    assert (tiles["top_trend"]["open"], tiles["top_growth"]["open"]) == ("1", "2") and "open" not in tiles["games"]
    steam = views.trend_tiles(views.trend_summary([]), "steam", 30)
    assert [t["id"] for t in steam] == ["games", "players", "top_growth"]
    assert steam[2]["text"] is None and steam[2]["value"] is None and steam[2]["open"] is None


def test_live_rows_key_each_row_by_game_id_in_rank_order():
    rows = [TrendRow(7, "A", None, 5, None, 1.0, None, None, None, NOW),
            TrendRow(3, "B", None, None, None, None, None, None, None, NOW)]
    live = views.live_rows(rows, "steam")
    assert [r["_id"] for r in live] == ["7", "3"]
    assert live[1]["players"] is None and live[0]["details"] == views.OPEN and "trend score" not in live[0]
