import math
from datetime import datetime, timedelta, timezone

import pytest

from gametrend.common.features import (HourlyHistory, HourlyPoint, ObservationRefs, Trailing,
                                       expected_players_features, expected_players_names, hourly_refs,
                                       least_squares_slope, predict, projection, projection_features,
                                       projection_names, to_players, trend_score)
from gametrend.common.metrics import Observation

H = timedelta(hours=1)


def t(day: int, hh: int, mm: int = 0) -> datetime:
    return datetime(2026, 11, day, hh, mm, tzinfo=timezone.utc)


def history(start: datetime, n: int, players=10, **kw) -> HourlyHistory:
    return HourlyHistory([HourlyPoint(start + i * H, players, **kw) for i in range(n)])


# --- names -----------------------------------------------------------------------------------------------

def test_names_leave_out_the_reference_levels():
    names = expected_players_names(["Action", "RPG", "Sim"])
    assert names[:2] == ["hour_1", "hour_2"] and "hour_0" not in names and len([n for n in names if n.startswith("hour_")]) == 23
    assert "genre_Action" not in names and names[23:25] == ["genre_RPG", "genre_Sim"]
    assert names[-3:] == ["age_days", "trailing_level", "like_ratio"]
    p = projection_names()
    assert p[:2] == ["level", "slope"] and p[-1] == "target_hour_23" and "target_hour_0" not in p


# --- trailing window -------------------------------------------------------------------------------------

def test_trailing_window_is_the_7_days_before_the_hour_excluding_it():
    h = HourlyHistory([HourlyPoint(t(1, 9), 1000),            # 7 d + 1 h before: outside
                       HourlyPoint(t(1, 10), 0),              # exactly 7 d before: inside
                       HourlyPoint(t(8, 9), 3),
                       HourlyPoint(t(8, 10), 999)])           # the hour itself: outside
    tr = h.trailing(t(8, 10, 35))
    assert tr.n_hours == 2
    assert tr.level == pytest.approx((math.log1p(0) + math.log1p(3)) / 2)


def test_trailing_skips_documents_without_players_and_has_no_level_when_empty():
    h = HourlyHistory([HourlyPoint(t(8, 8), None, up=1, down=1)])
    assert h.trailing(t(8, 10)) == Trailing(0, None, 0.5)


def test_like_ratio_is_the_latest_usable_votes_else_neutral():
    h = HourlyHistory([HourlyPoint(t(8, 5), 1, up=9, down=1),
                       HourlyPoint(t(8, 6), 1, up=0, down=0),     # up + down = 0: not usable
                       HourlyPoint(t(8, 7), 1, up=3, down=None),  # incomplete: not usable
                       HourlyPoint(t(8, 10), 1, up=1, down=1)])   # the hour itself: outside
    assert h.trailing(t(8, 10)).like_ratio == pytest.approx(0.9)
    assert history(t(8, 0), 5).trailing(t(8, 10)).like_ratio == 0.5


def test_history_rejects_duplicates_and_naive_times():
    with pytest.raises(ValueError):
        HourlyHistory([HourlyPoint(t(8, 1), 1), HourlyPoint(t(8, 1), 2)])
    with pytest.raises(ValueError):
        HourlyPoint(datetime(2026, 11, 8, 1), 1)
    with pytest.raises(ValueError):
        HourlyPoint(t(8, 1), 1.0)


# --- expected players ------------------------------------------------------------------------------------

LEVELS = ["Action", "RPG"]
CREATED = t(1, 10)


def test_expected_features_values():
    tr = Trailing(24, 2.5, 0.8)
    f = expected_players_features(t(8, 13), CREATED, "RPG", LEVELS, tr)
    assert f == {"hour_13": 1.0, "genre_RPG": 1.0, "age_days": pytest.approx(7.125), "trailing_level": 2.5,
                 "like_ratio": 0.8}


def test_reference_unseen_and_missing_genre_and_hour_0_have_no_one_hot():
    tr = Trailing(30, 1.0, 0.5)
    for genre in ("Action", "Horror", None):
        f = expected_players_features(t(8, 0), CREATED, genre, LEVELS, tr)
        assert set(f) == {"age_days", "trailing_level", "like_ratio"}


def test_expected_features_absent_without_created_or_on_cold_start():
    assert expected_players_features(t(8, 1), None, "RPG", LEVELS, Trailing(100, 1.0, 0.5)) is None
    assert expected_players_features(t(8, 1), CREATED, "RPG", LEVELS, Trailing(23, 1.0, 0.5)) is None
    assert expected_players_features(t(8, 1), CREATED, "RPG", LEVELS, Trailing(24, 1.0, 0.5)) is not None


# --- projection ------------------------------------------------------------------------------------------

def test_slope_of_exact_line_and_with_a_missing_point():
    pts = [(0.0, 4.0), (-1.0, 3.0), (-2.0, 2.0), (-3.0, 1.0)]
    assert least_squares_slope(pts) == pytest.approx(1.0)
    assert least_squares_slope([pts[0], pts[2], pts[3]]) == pytest.approx(1.0)
    with pytest.raises(ValueError):
        least_squares_slope([(0.0, 1.0), (0.0, 2.0)])


def test_projection_features_values():
    f = projection_features(t(8, 22, 5), 100, {1: 50, 2: None, 3: 20})
    assert f["level"] == pytest.approx(math.log1p(100))
    expected = least_squares_slope([(0, math.log1p(100)), (-1, math.log1p(50)), (-3, math.log1p(20))])
    assert f["slope"] == pytest.approx(expected)
    assert f["target_hour_1"] == 1.0 and len(f) == 3  # 22:05 + 3 h -> 01


def test_projection_target_hour_0_is_the_reference():
    assert set(projection_features(t(8, 21), 1, {1: 1, 2: 1})) == {"level", "slope"}


def test_projection_absent_without_players_or_with_fewer_than_2_refs():
    assert projection_features(t(8, 1), None, {1: 1, 2: 1, 3: 1}) is None
    assert projection_features(t(8, 1), 5, {1: 1}) is None
    assert projection_features(t(8, 1), 5, {}) is None
    assert projection_features(t(8, 1), 0, {1: 0, 3: 0}) == {"level": 0.0, "slope": 0.0, "target_hour_4": 1.0}


def test_hourly_refs_take_exact_hours():
    h = HourlyHistory([HourlyPoint(t(8, 9), 7), HourlyPoint(t(8, 8), None), HourlyPoint(t(8, 11), 1)])
    assert hourly_refs(h, t(8, 10)) == {1: 7, 2: None, 3: None}


def test_observation_refs_use_the_growth_reference_rule():
    obs = [Observation(t(8, 9, 14), 1),               # 1 h ref target 9:00: 14 min away
           Observation(t(8, 8, 44), 2),               # 16 min before 9:00: outside the tolerance
           Observation(t(8, 7, 45), 3),               # 2 h target 8:00: 15 min (boundary, inside)
           Observation(t(8, 8, 15), 4),               # 2 h target 8:00: 15 min, earlier wins on tie -> 3
           Observation(t(8, 6, 40), None)]            # without players: skipped
    refs = ObservationRefs(obs).refs(t(8, 10))
    assert refs[1] == 1 and refs[2] == 3 and refs[3] is None


# --- prediction ------------------------------------------------------------------------------------------

def test_predict_ignores_features_without_coefficients():
    coeffs = {"intercept": 1.0, "level": 2.0, "hour_5": 0.5}
    assert predict(coeffs, {"level": 3.0, "genre_Unknown": 1.0}) == pytest.approx(7.0)


def test_trend_score_and_projection_formulas():
    assert projection(math.log1p(41.5)) == pytest.approx(41.5)
    assert projection(-5.0) == 0.0 and to_players(-1.0) == 0.0
    assert trend_score(30, math.log1p(10)) == pytest.approx(3.0)
    assert trend_score(3, math.log1p(0.2)) == pytest.approx(3.0)  # denominator at least 1
