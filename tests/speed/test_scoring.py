import math
from datetime import datetime, timedelta, timezone

import pytest

from gametrend.common.features import (Trailing, expected_players_features, predict, projection,
                                       projection_features, trend_score)
from gametrend.common.metrics import Observation
from gametrend.speed.models import select_models
from gametrend.speed.parse import MetaEvent, VotesEvent
from gametrend.speed.scoring import (NO_TRAILING, GameContext, doc_to_observation, game_contexts, games_by_id,
                                     history_by_game, reduce_metas, reduce_players, reduce_votes, score_game,
                                     score_players, trailing_by_game)

from .helpers import doc, hourly_row, model_doc, pe, t


def chosen_of(*events):
    reduced = reduce_players(events)
    assert len(reduced) == 1
    return next(iter(reduced.values()))


# ------------------------------------------------------------------ reduction


def test_many_observations_in_one_bucket_give_one():
    # Roblox game events every minute: ~5 per bucket
    evs = [pe(t(f"12:0{m}"), players=10 + m, visits=100 + m) for m in range(5)] + [pe(t("12:05"), 20, 200)]
    chosen = chosen_of(*evs)
    assert [o.observed_at for o, _ in chosen] == [t("12:04"), t("12:05")]
    assert chosen[0][1].players == 14


def test_exact_tie_decided_by_favorites_not_arrival_order():
    a = pe(t("12:01"), 10, 100, favorites=1)
    b = pe(t("12:01"), 10, 100, favorites=2)
    assert chosen_of(a, b)[0][1].favorites == 2
    assert chosen_of(b, a)[0][1].favorites == 2


def test_games_are_kept_apart():
    reduced = reduce_players([pe(t("12:01"), gid=1), pe(t("12:01"), gid=2), pe(t("12:01"), gid=1, platform="steam")])
    assert set(reduced) == {("roblox", 1), ("roblox", 2), ("steam", 1)}


def test_reduce_votes_latest_then_values():
    v = [VotesEvent("roblox", 1, t("12:01"), 5, 1), VotesEvent("roblox", 1, t("12:03"), 6, 1),
         VotesEvent("roblox", 1, t("12:03"), 6, 2), VotesEvent("roblox", 1, t("12:06"), 7, 2)]
    assert reduce_votes(v) == [v[2], v[3]]
    assert reduce_votes(list(reversed(v))) == [v[2], v[3]]


def test_reduce_metas_latest_per_game_tie_by_content():
    a = MetaEvent("roblox", 1, t("12:00"), {"name": "A"})
    b = MetaEvent("roblox", 1, t("12:00"), {"name": "B"})
    c = MetaEvent("roblox", 1, t("11:00"), {"name": "Z"})
    assert reduce_metas([a, b, c]) == [b] == reduce_metas([c, b, a])


# ------------------------------------------------------------------ new_visits chain


def test_chain_without_predecessor():
    chosen = chosen_of(pe(t("12:01"), 10, 100), pe(t("12:06"), 10, 130), pe(t("12:11"), 10, 150))
    assert [u.new_visits for u in score_game(chosen, [])] == [None, 30, 20]


def test_chain_with_predecessor_from_mongo():
    chosen = chosen_of(pe(t("12:01"), 10, 100), pe(t("12:06"), 10, 130))
    history = [Observation(t("11:51"), 10, 80), Observation(t("11:56"), 10, 90)]
    assert [u.new_visits for u in score_game(chosen, history)] == [10, 30]


def test_predecessor_is_strictly_before_the_first_bucket():
    # MongoDB already has an older version of the first bucket: it is not its own predecessor
    chosen = chosen_of(pe(t("12:04"), 10, 110))
    history = [Observation(t("11:56"), 10, 90), Observation(t("12:01"), 10, 100)]
    assert score_game(chosen, history)[0].new_visits == 20


def test_reset_and_gap_give_missing():
    chosen = chosen_of(pe(t("12:01"), 10, 100), pe(t("12:06"), 10, 50))
    assert [u.new_visits for u in score_game(chosen, [Observation(t("11:56"), 10, 90)])] == [10, None]
    gap = chosen_of(pe(t("12:01"), 10, 100))
    assert score_game(gap, [Observation(t("11:00"), 10, 90)])[0].new_visits is None  # 61 min
    edge = chosen_of(pe(t("12:01"), 10, 100))
    assert score_game(edge, [Observation(t("11:01"), 10, 90)])[0].new_visits == 10  # exactly 1 h


def test_steam_has_no_new_visits():
    chosen = chosen_of(pe(t("12:01"), 5, platform="steam"), pe(t("12:06"), 6, platform="steam"))
    assert [u.new_visits for u in score_game(chosen, [])] == [None, None]


# ------------------------------------------------------------------ growth


def test_growth_from_history_and_from_the_micro_batch():
    chosen = chosen_of(pe(t("13:01"), 150, 100), pe(t("13:06"), 300, 110))
    history = [Observation(t("12:01"), 100, 50)]
    updates = score_game(chosen, history)
    assert updates[0].growths == {"growth_1h": 50.0}
    assert updates[1].growths == {"growth_1h": 200.0}  # reference 12:01 is 5 min from the 12:06 target


def test_newer_version_of_a_bucket_in_the_batch_wins_over_mongo():
    # the reference bucket 12:00 is in MongoDB (12:01) and in the micro-batch (12:04, newer)
    chosen = chosen_of(pe(t("12:04"), 200, 100), pe(t("13:04"), 400, 200))
    history = [Observation(t("12:01"), 100, 90)]
    updates = score_game(chosen, history)
    assert updates[1].growths["growth_1h"] == 100.0  # against 200, not 100


def test_reference_zero_or_missing_players_gives_no_growth():
    chosen = chosen_of(pe(t("13:01"), 10, 100))
    assert score_game(chosen, [Observation(t("12:01"), 0, 50)])[0].growths == {}
    assert score_game(chosen, [Observation(t("12:01"), None, 50)])[0].growths == {}


def test_current_zero_is_minus_100():
    chosen = chosen_of(pe(t("13:01"), 0, 100))
    assert score_game(chosen, [Observation(t("12:01"), 10, 50)])[0].growths == {"growth_1h": -100.0}


# ------------------------------------------------------------------ MongoDB documents


def test_doc_to_observation():
    assert doc_to_observation(doc(t("12:01"), players=3, visits=7)) == Observation(t("12:01"), 3, 7)
    assert doc_to_observation({"platform": "roblox", "id": 1, "ts": t("12:00"), "up": 1}) is None  # votes only
    with pytest.raises(ValueError):
        doc_to_observation({"observed_at": t("12:01").replace(tzinfo=None)})


def test_score_players_uses_each_games_own_history():
    reduced = reduce_players([pe(t("13:01"), 20, gid=1), pe(t("13:01"), 20, gid=2)])
    history = history_by_game([doc(t("12:01"), players=10, gid=1), doc(t("12:01"), players=40, gid=2)])
    updates = score_players(reduced, history)
    assert [(u.event.id, u.growths["growth_1h"]) for u in updates] == [(1, 100.0), (2, -50.0)]
    assert all(u.bucket.tzinfo == timezone.utc for u in updates)


# ------------------------------------------------------------------ model scores (trend score, projection)

LEVELS = ["Action", "RPG"]
PROJ = select_models([model_doc(coeffs={"level": 1.0, "level_24h": -0.5, "level_21h": 0.5,
                                         "target_hour_15": 0.1})]).get("projection_3h", "roblox")
EXP = select_models([model_doc(model="expected_players", coeffs={"age_days": 0.01, "trailing_level": 0.8,
                                                                 "like_ratio": 0.3, "genre_RPG": 0.2, "hour_12": 0.1},
                               genre_levels=LEVELS)]).get("expected_players", "roblox")
CREATED = datetime(2026, 1, 1, tzinfo=timezone.utc)
FULL = Trailing(24, 3.0, 0.9)


def _history_hours(*hours_back, players=100, base=t("12:00")):
    return [Observation(base - timedelta(hours=h) + timedelta(minutes=2), players=players + h) for h in hours_back]


def test_projection_uses_references_anchored_on_the_bucket_start():
    hist = _history_hours(24, 21, 2)  # observed at 12:02 and 15:02 the day before, 10:02 (not a reference)
    [u] = score_game(chosen_of(pe(t("12:04"), players=120)), hist, GameContext(projection=PROJ))
    refs = {24: 124, 21: 121}
    expected = projection(predict(PROJ.coeffs, projection_features(t("12:00"), 120, refs)))
    assert u.scores == {"projection_3h": pytest.approx(expected)}


def test_projection_absent_with_a_missing_reference_or_without_model():
    [u] = score_game(chosen_of(pe(t("12:04"), players=120)), _history_hours(24), GameContext(projection=PROJ))
    assert u.scores == {}
    [u] = score_game(chosen_of(pe(t("12:04"), players=120)), _history_hours(24, 21), GameContext())
    assert u.scores == {}


def test_projection_references_can_come_from_the_micro_batch():
    evs = [pe(t("12:02", day=5), players=80), pe(t("15:02", day=5), players=90), pe(t("12:02"), players=100)]
    updates = score_game(chosen_of(*evs), [], GameContext(projection=PROJ))
    assert "projection_3h" not in updates[0].scores and "projection_3h" not in updates[1].scores
    assert "projection_3h" in updates[2].scores  # refs at 24 h and 21 h from the earlier buckets


def test_trend_score_with_the_common_features():
    ctx = GameContext(expected=EXP, created=CREATED, genre_l1="RPG", trailing={t("12:00"): FULL})
    [u] = score_game(chosen_of(pe(t("12:04"), players=50)), [], ctx)
    f = expected_players_features(t("12:00"), CREATED, "RPG", LEVELS, FULL)
    assert f["genre_RPG"] == 1.0 and f["hour_12"] == 1.0
    assert u.scores == {"trend_score": pytest.approx(trend_score(50, predict(EXP.coeffs, f)))}


def test_trend_score_takes_the_trailing_values_of_the_bucket_hour():
    ctx = GameContext(expected=EXP, created=CREATED, trailing={t("12:00"): FULL, t("13:00"): Trailing(30, 1.0, 0.5)})
    a, b = score_game(chosen_of(pe(t("12:57"), players=50), pe(t("13:01"), players=50)), [], ctx)
    assert a.scores["trend_score"] != b.scores["trend_score"]


@pytest.mark.parametrize("ctx", [
    GameContext(created=CREATED, trailing={t("12:00"): FULL}),                         # no model
    GameContext(expected=EXP, trailing={t("12:00"): FULL}),                            # no created
    GameContext(expected=EXP, created=CREATED, trailing={t("12:00"): Trailing(23, 3.0, 0.5)}),  # cold start
    GameContext(expected=EXP, created=CREATED),                                        # no hourly documents
])
def test_trend_score_absent(ctx):
    [u] = score_game(chosen_of(pe(t("12:04"), players=50)), [], ctx)
    assert "trend_score" not in u.scores


def test_no_players_gives_no_scores():
    ctx = GameContext(expected=EXP, projection=PROJ, created=CREATED, trailing={t("12:00"): FULL})
    [u] = score_game(chosen_of(pe(t("12:04"), players=None)), _history_hours(1, 2, 3), ctx)
    assert u.scores == {}


def test_zero_players_is_scored():
    ctx = GameContext(expected=EXP, projection=PROJ, created=CREATED, trailing={t("12:00"): FULL})
    [u] = score_game(chosen_of(pe(t("12:04"), players=0)), _history_hours(24, 21), ctx)
    assert u.scores["trend_score"] == 0.0 and u.scores["projection_3h"] >= 0.0


def test_contexts_give_steam_no_expected_model_and_roblox_its_games_values():
    models = select_models([model_doc(model="expected_players", coeffs={"age_days": 0.1}),
                            model_doc(platform="steam", coeffs={"level": 1.0})])
    ctx = game_contexts([("roblox", 1), ("roblox", 2), ("steam", 730)], models,
                        {1: {"created": CREATED, "genre_l1": "RPG"}}, {1: {t("12:00"): FULL}})
    assert ctx[("roblox", 1)].expected is not None and ctx[("roblox", 1)].projection is None
    assert ctx[("roblox", 1)].genre_l1 == "RPG" and ctx[("roblox", 1)].trailing == {t("12:00"): FULL}
    assert ctx[("roblox", 2)].created is None and ctx[("roblox", 2)].trailing == {}
    assert ctx[("steam", 730)].expected is None and ctx[("steam", 730)].projection is not None


def test_games_by_id_keeps_missing_values_absent():
    out = games_by_id([{"id": 1, "created": CREATED, "genre_l1": "RPG"}, {"id": 2}])
    assert out == {1: {"created": CREATED, "genre_l1": "RPG"}, 2: {}}
    with pytest.raises(ValueError, match="tz_aware"):
        games_by_id([{"id": 3, "created": datetime(2026, 1, 1)}])


def test_trailing_rows_go_through_the_common_function():
    rows = [hourly_row(1, t("12:00"), 2, math.log1p(9) + math.log1p(99), up=3, down=1, vote_at=t("10:00")),
            hourly_row(1, t("13:00"), 0, 0.0),
            hourly_row(2, t("12:00"), 30, 60.0, up=5, down=5, vote_at=None)]  # no usable votes: at is null
    out = trailing_by_game(rows)
    assert out[1][t("12:00")] == Trailing(2, (math.log1p(9) + math.log1p(99)) / 2, 0.75)
    assert out[1][t("13:00")] == NO_TRAILING
    assert out[2][t("12:00")] == Trailing(30, 2.0, 0.5)


def test_trailing_rows_reject_naive_hours_and_non_integer_votes():
    with pytest.raises(ValueError, match="tz_aware"):
        trailing_by_game([hourly_row(1, datetime(2026, 11, 6, 12), 1, 1.0)])
    with pytest.raises(ValueError, match="integer"):
        trailing_by_game([hourly_row(1, t("12:00"), 1, 1.0, up=1.5, down=1, vote_at=t("11:00"))])
