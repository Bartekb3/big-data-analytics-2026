import math
from datetime import datetime, timedelta, timezone

import pytest

from gametrend.common.features import (EXPECTED_PLAYERS, PROJECTION_3H, HourlyHistory, HourlyPoint,
                                       InvalidModel, ObservationRefs, Trailing, check_model,
                                       expected_players_features, expected_players_names, hourly_refs,
                                       predict, projection, projection_features,
                                       projection_names, to_players, trailing_from_parts, trend_score)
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
    assert "genre_Action" not in names and names[24:26] == ["genre_RPG", "genre_Sim"]
    assert names[23] == "weekend" and names[-3:] == ["age_days", "trailing_level", "like_ratio"]
    p = projection_names()
    assert p[:3] == ["level", "level_24h", "level_21h"] and p[-1] == "target_hour_23" and "target_hour_0" not in p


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
    f = expected_players_features(t(8, 13), CREATED, "RPG", LEVELS, tr)  # 8 Nov 2026: Sunday
    assert f == {"hour_13": 1.0, "weekend": 1.0, "genre_RPG": 1.0, "age_days": pytest.approx(7.125), "trailing_level": 2.5,
                 "like_ratio": 0.8}


def test_reference_unseen_and_missing_genre_and_hour_0_have_no_one_hot():
    tr = Trailing(30, 1.0, 0.5)
    for genre in ("Action", "Horror", None):
        f = expected_players_features(t(9, 0), CREATED, genre, LEVELS, tr)  # Monday: no weekend one-hot
        assert set(f) == {"age_days", "trailing_level", "like_ratio"}


def test_weekend_is_saturday_and_sunday_utc():
    tr = Trailing(30, 1.0, 0.5)
    days = {d: "weekend" in expected_players_features(t(d, 12), CREATED, None, LEVELS, tr) for d in range(6, 11)}
    assert days == {6: False, 7: True, 8: True, 9: False, 10: False}  # Fri, Sat, Sun, Mon, Tue
    assert "weekend" in expected_players_features(t(7, 0), CREATED, None, LEVELS, tr)        # Sat 00:00
    assert "weekend" not in expected_players_features(t(8, 23, 59) + timedelta(minutes=1), CREATED, None, LEVELS, tr)


def test_expected_features_absent_without_created_or_on_cold_start():
    assert expected_players_features(t(8, 1), None, "RPG", LEVELS, Trailing(100, 1.0, 0.5)) is None
    assert expected_players_features(t(8, 1), CREATED, "RPG", LEVELS, Trailing(23, 1.0, 0.5)) is None
    assert expected_players_features(t(8, 1), CREATED, "RPG", LEVELS, Trailing(24, 1.0, 0.5)) is not None


# --- projection ------------------------------------------------------------------------------------------

def test_projection_features_values():
    f = projection_features(t(8, 22, 5), 100, {24: 50, 21: 20})
    assert f["level"] == pytest.approx(math.log1p(100))
    assert f["level_24h"] == pytest.approx(math.log1p(50)) and f["level_21h"] == pytest.approx(math.log1p(20))
    assert f["target_hour_1"] == 1.0 and len(f) == 4  # 22:05 + 3 h -> 01


def test_projection_target_hour_0_is_the_reference():
    assert set(projection_features(t(8, 21), 1, {24: 1, 21: 1})) == {"level", "level_24h", "level_21h"}


def test_projection_absent_without_players_or_with_a_missing_or_zero_reference():
    assert projection_features(t(8, 1), None, {24: 1, 21: 1}) is None
    assert projection_features(t(8, 1), 5, {24: 1}) is None
    assert projection_features(t(8, 1), 5, {21: 1, 24: None}) is None
    assert projection_features(t(8, 1), 5, {}) is None
    assert projection_features(t(8, 1), 5, {24: 0, 21: 7}) is None
    assert projection_features(t(8, 1), 5, {24: 7, 21: 0}) is None
    assert projection_features(t(8, 1), 0, {24: 1, 21: 1}) == {"level": 0.0, "level_24h": math.log1p(1),
                                                              "level_21h": math.log1p(1), "target_hour_4": 1.0}


def test_hourly_refs_take_exact_hours():
    h = HourlyHistory([HourlyPoint(t(7, 10), 7), HourlyPoint(t(7, 13), None), HourlyPoint(t(7, 12), 1)])
    assert hourly_refs(h, t(8, 10)) == {24: 7, 21: None}


def test_observation_refs_use_the_growth_reference_rule():
    obs = [Observation(t(7, 10, 14), 1),              # 24 h ref target 10:00: 14 min away
           Observation(t(7, 9, 44), 2),               # 16 min before 10:00: outside the tolerance
           Observation(t(7, 12, 45), 3),              # 21 h target 13:00: 15 min (boundary, inside)
           Observation(t(7, 13, 15), 4),              # 21 h target 13:00: 15 min, earlier wins on tie -> 3
           Observation(t(7, 10, 5), None)]            # without players: skipped
    assert ObservationRefs(obs).refs(t(8, 10)) == {24: 1, 21: 3}
    assert ObservationRefs(obs[1:2]).refs(t(8, 10)) == {24: None, 21: None}


# --- prediction ------------------------------------------------------------------------------------------

def test_predict_ignores_features_without_coefficients():
    coeffs = {"intercept": 1.0, "level": 2.0, "hour_5": 0.5}
    assert predict(coeffs, {"level": 3.0, "genre_Unknown": 1.0}) == pytest.approx(7.0)


def test_trend_score_and_projection_formulas():
    assert projection(math.log1p(41.5)) == pytest.approx(41.5)
    assert projection(-5.0) == 0.0 and to_players(-1.0) == 0.0
    assert trend_score(30, math.log1p(10)) == pytest.approx(3.0)
    assert trend_score(3, math.log1p(0.2)) == pytest.approx(3.0)  # denominator at least 1


# --- trailing from parts ---------------------------------------------------------------------------------

def test_trailing_from_parts_divides_and_falls_back_to_neutral_votes():
    assert trailing_from_parts(4, 8.0, 3, 1) == Trailing(4, 2.0, 0.75)
    assert trailing_from_parts(4, 8.0, None, None).like_ratio == 0.5
    assert trailing_from_parts(4, 8.0, 0, 0).like_ratio == 0.5          # up + down = 0: not usable
    assert trailing_from_parts(4, 8.0, 5, None).like_ratio == 0.5
    assert trailing_from_parts(0, None, None, None) == Trailing(0, None, 0.5)
    assert trailing_from_parts(0, 0.0, 2, 2) == Trailing(0, None, 0.5)  # an empty $sum is 0, still no level


def test_trailing_from_parts_rejects_bad_values():
    for args in [(-1, None, None, None), (True, 1.0, None, None), (2, None, None, None), (2, float("nan"), None, None),
                 (2, 1.0, 1.5, 1), (2, 1.0, 1, True)]:
        with pytest.raises(ValueError):
            trailing_from_parts(*args)


def test_history_trailing_equals_trailing_from_its_parts():
    h = HourlyHistory([HourlyPoint(t(8, 6), 5, up=8, down=2), HourlyPoint(t(8, 7), None, up=1, down=1),
                       HourlyPoint(t(8, 8), 7, up=0, down=0), HourlyPoint(t(8, 9), 0)])
    parts = trailing_from_parts(3, math.log1p(5) + math.log1p(7) + math.log1p(0), 1, 1)
    assert h.trailing(t(8, 10, 30)) == parts


# --- model check -----------------------------------------------------------------------------------------

def _model(model=PROJECTION_3H, platform="roblox", features=None, coeffs=None, levels=None):
    features = list(projection_names() if features is None else features)
    doc = {"model": model, "platform": platform,
           "coeffs": coeffs if coeffs is not None else {**{f: 0.1 for f in features}, "intercept": 1.0},
           "preprocessing": {"features": features}}
    if levels is not None:
        doc["preprocessing"]["genre_levels"] = levels
    return doc


def test_check_model_accepts_documents_built_from_the_names():
    check_model(_model())
    check_model(_model(platform="steam"))
    levels = ["Action", "RPG"]
    check_model(_model(EXPECTED_PLAYERS, features=expected_players_names(levels), levels=levels))
    check_model(_model(features=["level", "level_24h"]))  # a subset of the computed names is allowed


@pytest.mark.parametrize("doc, match", [
    (_model(EXPECTED_PLAYERS, platform="steam", features=["age_days"], levels=[]), "unknown model/platform"),
    (_model(model="other"), "unknown model/platform"),
    (_model(coeffs={"level_24h": 1.0, "intercept": 0.0}, features=["level", "level_24h"]), r"missing \['level'\]"),
    (_model(coeffs={"level": 1.0, "level_24h": 1.0}, features=["level", "level_24h"]), r"missing \['intercept'\]"),
    (_model(coeffs={"level": 1.0, "level_24h": 1.0, "x": 1.0, "intercept": 0.0}, features=["level", "level_24h"]),
     r"extra \['x'\]"),
    (_model(features=["level", "level_24h", "level"]), "duplicates"),
    (_model(features=["level", "momentum"]), r"not computed for projection_3h: \['momentum'\]"),
    (_model(EXPECTED_PLAYERS, features=["genre_RPG", "age_days"], levels=["RPG"]), r"\['genre_RPG'\]"),  # reference
    (_model(EXPECTED_PLAYERS, features=["age_days"]), "genre_levels must be a list"),
    (_model(coeffs={"level": float("nan"), "level_24h": 1.0, "intercept": 0.0}, features=["level", "level_24h"]),
     "not finite numbers"),
    (_model(coeffs={"level": "1", "level_24h": 1.0, "intercept": 0.0}, features=["level", "level_24h"]), "not finite numbers"),
    ({"model": PROJECTION_3H, "platform": "roblox", "coeffs": {"intercept": 1.0}}, "must be objects"),
])
def test_check_model_rejects_documents_that_do_not_fit(doc, match):
    with pytest.raises(InvalidModel, match=match):
        check_model(doc)
