import math
from datetime import date, datetime, timedelta, timezone

import pytest

from gametrend.common.features import EXPECTED_PLAYERS, PROJECTION_3H, expected_players_names, projection_names
from gametrend.ml.training import (PAIRS, FitFailed, Row, Skipped, TrainingData, complete_days, constant_columns, day_end,
                                   evaluate_expected, evaluate_projection, evaluation_day, expected_rows, fit_coeffs,
                                   genre_levels, histories, missing_hours, projection_rows, read_ranges,
                                   retrain_days, train_run, vectorize)

from .training_helpers import E, TRAIN_DAYS, dataset, numpy_fit, utc

H = timedelta(hours=1)


def hours_of(d: int, n: int, start: int = 0) -> set[datetime]:
    return {utc(d, start + i) for i in range(n)}


# --- days and ranges -------------------------------------------------------------------------------------

def test_complete_day_threshold():
    hours = hours_of(9, 20) | hours_of(10, 19)
    assert complete_days(hours, 20) == {date(2026, 11, 9)}


def test_missing_hours():
    assert missing_hours({utc(11, 0), utc(11, 2)}, utc(11, 0), 3 * H) == [utc(11, 1)]
    assert missing_hours(hours_of(11, 3), utc(11, 0), 3 * H) == []


@pytest.mark.parametrize("available_end, e", [
    (utc(11, 3), date(2026, 11, 10)),   # closed hours up to the end of E + 3 h
    (utc(11, 2), date(2026, 11, 9)),    # one hour short: the previous day
    (utc(11, 0), date(2026, 11, 9)),    # just entered a new day: not yet
    (utc(11, 23), date(2026, 11, 10)),
])
def test_evaluation_day_needs_three_hours_after_it(available_end, e):
    assert evaluation_day(available_end) == e


def test_retrain_days_window():
    e = date(2026, 11, 10)
    complete = {date(2026, 11, d) for d in (3, 4, 6, 8, 9, 10)}
    assert retrain_days(e, complete) == [date(2026, 11, d) for d in (4, 6, 8, 9)]  # 3 Nov: 7 days before
    assert retrain_days(e, {date(2026, 11, 9), e}) is None                       # only 1 training day
    assert retrain_days(e, {date(2026, 11, 8), date(2026, 11, 9)}) == [date(2026, 11, 8), date(2026, 11, 9)]


def test_read_ranges_boundaries():
    r = read_ranges(date(2026, 11, 6), date(2026, 11, 10))
    assert r.hourly_from == utc(6, 0) - timedelta(days=7)  # the trailing window covers the 24 h reference
    assert r.hourly_to == utc(11, 3)
    assert r.buckets_from == utc(8, 23, 40)    # start of E - 24 h - 15 min - 5 min (observed_at after ts)
    assert r.buckets_to == utc(11, 3, 15)      # end of E + 3 h + 15 min


# --- rows ------------------------------------------------------------------------------------------------

def _rows(points, platform="roblox"):
    return [{"platform": platform, "id": gid, "hour_ts": ts, "players": p} for gid, ts, p in points]


def test_expected_rows_leave_out_cold_start_and_games_without_created():
    pts = [(1, utc(8, 0) + i * H, 10) for i in range(30)] + [(2, utc(8, 0) + i * H, 10) for i in range(30)]
    hists = histories(_rows(pts), "roblox")
    games = {("roblox", 1): {"genre_l1": "RPG", "created": utc(1, 0)}, ("roblox", 2): {"created": None}}
    rows = expected_rows(hists, games, {date(2026, 11, 9)}, ["RPG"])
    assert {r.gid for r in rows} == {1}
    assert [r.ts for r in rows] == [utc(9, 0) + i * H for i in range(6)]  # 24 earlier hours from 9 Nov 00:00 on
    assert rows[0].label == pytest.approx(math.log1p(10)) and rows[0].players == 10


def test_genre_levels_come_from_rows_after_the_filters():
    pts = [(1, utc(8, 0) + i * H, 10) for i in range(30)] + [(2, utc(9, 0) + i * H, 10) for i in range(5)]
    hists = histories(_rows(pts), "roblox")
    games = {("roblox", 1): {"genre_l1": "RPG", "created": utc(1, 0)},
             ("roblox", 2): {"genre_l1": "Horror", "created": utc(1, 0)},  # every row a cold start
             ("roblox", 3): {"genre_l1": "Sim", "created": utc(1, 0)}}     # no rows at all
    assert genre_levels(hists, games, {date(2026, 11, 9)}) == ["RPG"]


def test_projection_rows_need_the_target_and_both_references():
    pts = [(5, utc(8, h), 50 + h) for h in (3, 4, 5, 6, 8)] + [(5, utc(9, h), 100 + h) for h in (3, 4, 5, 6, 7)]
    rows = projection_rows(histories(_rows(pts, "steam"), "steam"), {date(2026, 11, 9)})
    # 9 Nov 03: refs 8 Nov 03 (24 h) and 06 (21 h), target 06 -> a row; 04: 21 h ref (8 Nov 07) missing;
    # 05: target 08 missing; 06, 07: a reference missing; 8 Nov hours are not training days
    assert [r.ts for r in rows] == [utc(9, 3)]
    assert rows[0].label == pytest.approx(math.log1p(106))
    assert rows[0].features["level_24h"] == pytest.approx(math.log1p(53))
    assert rows[0].features["level_21h"] == pytest.approx(math.log1p(56))


# --- fit -------------------------------------------------------------------------------------------------

def _row(features, label=1.0):
    return Row(1, utc(9, 0), features, label, 1)


def test_vectorize_fills_absent_one_hot_and_rejects_unknown_features():
    X, y = vectorize([_row({"a": 2.0}), _row({"b": 1.0}, 3.0)], ["a", "b"])
    assert X == [[2.0, 0.0], [0.0, 1.0]] and y == [1.0, 3.0]
    with pytest.raises(ValueError):
        vectorize([_row({"c": 1.0})], ["a"])


def test_constant_columns():
    assert constant_columns([[1, 0, 5], [2, 0, 5]], ["a", "b", "c"]) == ["b", "c"]


def test_fit_skips_too_few_rows_constant_columns_failures_and_non_finite():
    rows = [_row({"a": float(i)}, float(i)) for i in range(5)]
    with pytest.raises(Skipped, match="5 training rows"):
        fit_coeffs(rows, ["a"], numpy_fit, 6)
    with pytest.raises(Skipped, match="constant"):
        fit_coeffs(rows, ["a", "b"], numpy_fit, 1)

    def singular(X, y):
        raise FitFailed("singular matrix")

    with pytest.raises(Skipped, match="singular matrix"):
        fit_coeffs(rows, ["a"], singular, 1)
    with pytest.raises(Skipped, match="non-finite"):
        fit_coeffs(rows, ["a"], lambda X, y: ([float("nan")], 0.0), 1)
    assert fit_coeffs(rows, ["a"], numpy_fit, 1) == pytest.approx({"a": 1.0, "intercept": 0.0}, abs=1e-9)


def test_other_fit_errors_propagate():
    """Spark or Py4J down is not a property of the data: the run fails instead of skipping the pair."""
    rows = [_row({"a": float(i)}, float(i)) for i in range(5)]

    def spark_down(X, y):
        raise RuntimeError("Py4JError: An error occurred while calling readRDDFromFile")

    with pytest.raises(RuntimeError, match="Py4JError"):
        fit_coeffs(rows, ["a"], spark_down, 1)


# --- evaluation ------------------------------------------------------------------------------------------

def test_expected_evaluation_r2_on_log_scale_and_errors_in_players():
    coeffs = {"intercept": 0.0, "x": 1.0}
    # the model predicts x, the baseline predicts the trailing level
    rows = [Row(1, utc(10, 0), {"x": math.log1p(9), "trailing_level": math.log1p(19)}, math.log1p(9), 9),
            Row(2, utc(10, 0), {"x": math.log1p(99), "trailing_level": math.log1p(103)}, math.log1p(103), 103)]
    out = evaluate_expected(coeffs, rows)
    assert out["n_eval"] == 2
    assert out["mae"] == pytest.approx((0 + 4) / 2)
    assert out["rmse"] == pytest.approx(math.sqrt((0 + 4 ** 2) / 2))
    mean = (math.log1p(9) + math.log1p(103)) / 2
    ss_tot = (math.log1p(9) - mean) ** 2 + (math.log1p(103) - mean) ** 2
    assert out["r2"] == pytest.approx(1 - (math.log1p(103) - math.log1p(99)) ** 2 / ss_tot)
    assert out["mae_trailing"] == pytest.approx((10 + 0) / 2)
    assert out["rmse_trailing"] == pytest.approx(math.sqrt((10 ** 2 + 0) / 2))
    assert out["r2_trailing"] == pytest.approx(1 - (math.log1p(9) - math.log1p(19)) ** 2 / ss_tot)
    assert evaluate_expected(coeffs, []) == {}
    one = evaluate_expected(coeffs, rows[:1])  # one row: targets do not vary
    assert "r2" not in one and "r2_trailing" not in one and one["mae_trailing"] == pytest.approx(10)


def _bucket(gid, ts, players):
    return {"platform": "steam", "id": gid, "ts": ts, "observed_at": ts + timedelta(seconds=30), "players": players}


def test_projection_evaluation_scores_only_targets_with_both_baselines():
    coeffs = {"intercept": math.log1p(50), "level": 0.0, "level_24h": 0.0, "level_21h": 0.0}  # always 50
    e = date(2026, 11, 10)
    b = [_bucket(1, utc(10, 12), 46),                      # scored: refs 9 Nov 12 and 15
         _bucket(1, utc(10, 15), 60),                      # its target; not scored (21 h ref, target missing)
         _bucket(1, utc(9, 12), 5),                        # its 24 h reference (outside E: not scored)
         _bucket(1, utc(9, 15), 30),                       # its 21 h reference and "same time yesterday"
         _bucket(1, utc(10, 13), 47),                      # target 16 missing: not scored
         _bucket(2, utc(10, 12), 10),                      # no references: not scored
         _bucket(3, utc(10, 12), 10), _bucket(3, utc(10, 15), 20),
         _bucket(3, utc(9, 15), 15)]                       # target and baselines, no 24 h reference
    out = evaluate_projection(coeffs, b, "steam", e)
    assert out["n"] == 1
    assert out["mae_model"] == pytest.approx(10.0)    # |50 - 60|
    assert out["mae_now"] == pytest.approx(14.0)      # |46 - 60|
    assert out["mae_yesterday"] == pytest.approx(30.0)
    assert out["rmse_model"] == pytest.approx(10.0) and out["rmse_yesterday"] == pytest.approx(30.0)
    assert not any(k.startswith("r2_") for k in out)       # one target: no variance, no R²
    assert evaluate_projection(coeffs, b, "roblox", e) is None


def test_prediction_scores_mae_rmse_in_players_and_r2_on_the_log_scale():
    from gametrend.ml.training import prediction_scores
    out = prediction_scores([10.0, 30.0], [20.0, 30.0], "now")
    assert out["mae_now"] == pytest.approx(5.0)                 # (10 + 0) / 2
    assert out["rmse_now"] == pytest.approx(math.sqrt(50.0))    # sqrt((100 + 0) / 2)
    logs = [math.log1p(20), math.log1p(30)]
    mean = sum(logs) / 2
    expected = 1 - (math.log1p(10) - logs[0]) ** 2 / sum((y - mean) ** 2 for y in logs)
    assert out["r2_now"] == pytest.approx(expected)
    perfect = prediction_scores([20.0, 30.0], [20.0, 30.0], "model")
    assert (perfect["mae_model"], perfect["rmse_model"], perfect["r2_model"]) == (0.0, 0.0, 1.0)
    assert "r2_model" not in prediction_scores([5.0, 6.0], [7.0, 7.0], "model")   # constant targets


# --- run -------------------------------------------------------------------------------------------------

def _data(**kw):
    hourly, buckets, games = dataset(**kw)
    from gametrend.ml.sources import games_index
    return TrainingData(hourly, buckets, games_index(games))


def test_train_run_documents():
    result = train_run(_data(), E, {"roblox": TRAIN_DAYS, "steam": TRAIN_DAYS}, "bootstrap", numpy_fit)
    assert result.skipped == []
    assert [(r.model, r.platform) for r in result.results] == list(PAIRS)
    ep = result.results[0].coeffs
    assert ep["preprocessing"]["genre_levels"] == ["Action", "Obby", "RPG", "Sim"]
    assert ep["preprocessing"]["features"] == expected_players_names(["Action", "Obby", "RPG", "Sim"])
    assert set(ep["coeffs"]) == set(ep["preprocessing"]["features"]) | {"intercept"}
    assert ep["trained_at"] == day_end(E) == datetime(2026, 11, 11, tzinfo=timezone.utc)
    assert (ep["train_from"], ep["train_to"]) == (utc(6, 0), utc(9, 0))
    assert ep["source"] == "bootstrap" and ep["n_eval"] > 0 and {"r2", "rmse", "mae", "mae_trailing", "rmse_trailing", "r2_trailing"} <= ep.keys()
    assert result.results[0].health is None
    for r in result.results[1:]:
        assert r.coeffs["preprocessing"] == {"features": projection_names()}
        assert "r2" not in r.coeffs
        h = r.health
        assert (h["platform"], h["source"], h["evaluated_at"]) == (r.platform, "bootstrap", day_end(E))
        assert h["n"] > 0 and h["mae_model"] >= 0


def test_a_pair_that_cannot_be_fitted_does_not_stop_the_others():
    result = train_run(_data(), E, {"roblox": TRAIN_DAYS, "steam": TRAIN_DAYS}, "retrain", numpy_fit, min_rows=600)
    # data from 5 Nov 05:00: the trend score cold start and the 24 h projection reference both leave
    # 19 + 72 = 91 rows per game: 8 Roblox games 728 rows, 6 Steam games 546
    assert [(m, p) for m, p, _ in result.skipped] == [(PROJECTION_3H, "steam")]
    assert [(r.model, r.platform) for r in result.results] == [(EXPECTED_PLAYERS, "roblox"), (PROJECTION_3H, "roblox")]


def test_train_run_rejects_training_days_not_before_e():
    with pytest.raises(ValueError):
        train_run(_data(), E, {"roblox": [*TRAIN_DAYS, E]}, "retrain", numpy_fit, pairs=[(PROJECTION_3H, "roblox")])
