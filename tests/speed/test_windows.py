from datetime import timedelta

import pytest
from bson.int64 import Int64

from gametrend.common.metrics import Observation, bucket_start
from gametrend.speed.windows import (game_ranges, games_filter, growth_range, history_filter, level_range,
                                     merge_ranges, predecessor_range, target_hours, trailing_pipeline)

from .helpers import t

H = timedelta(hours=1)


def test_predecessor_range_is_one_hour_and_five_minutes_before_the_first_bucket():
    first = Observation(t("12:03"), players=1, visits=1)
    assert predecessor_range(first) == (t("10:55"), t("12:00"))


def test_growth_range_bounds():
    first = Observation(t("12:03"), players=1)
    last = Observation(t("12:27"), players=1)
    # first observed_at - h - 15 min tolerance - 5 min ts lag .. last observed_at - h + 15 min
    assert growth_range(first, last, H) == (t("10:43"), t("11:42"))
    assert growth_range(first, last, 24 * H) == (t("11:43", day=5), t("12:42", day=5))


def test_references_at_both_tolerance_edges_lie_in_the_range():
    first = last = Observation(t("12:04:59"), players=1)
    start, end = growth_range(first, last, H)
    for ref_observed_at in (t("10:49:59"), t("11:19:59")):  # observed_at - 1 h -+ 15 min
        assert start <= bucket_start(ref_observed_at) <= end


def test_game_ranges_steam_has_no_predecessor():
    roblox = game_ranges([Observation(t("12:03"), players=1, visits=5)])
    steam = game_ranges([Observation(t("12:03"), players=1)])
    assert len(roblox) == 6 and len(steam) == 5  # 3 growth + 2 projection references (+ predecessor)
    assert game_ranges([]) == []


def test_merge_normal_operation_gives_few_ranges():
    # many games covering the same ~24 minutes: their ranges collapse into one per horizon (+ predecessor)
    ranges = []
    for minute in range(0, 4):
        first = Observation(t(f"12:0{minute}"), players=1, visits=1)
        last = Observation(t(f"12:2{minute}"), players=1, visits=1)
        ranges += game_ranges([first, last])
    merged = merge_ranges(ranges)
    # the 24 h projection reference lies within the 24 h growth range; 1 h range and predecessor overlap
    # -> 4 ranges (24 h, 21 h reference, 3 h, 1 h + predecessor)
    assert len(merged) == 4
    assert merged[0] == (t("11:40", day=5), t("12:38", day=5))
    assert merged[1] == (t("14:40", day=5), t("15:35", day=5))
    assert merged[-1] == (t("10:40"), t("12:00"))


def test_merge_one_late_event_adds_a_narrow_range_only():
    normal = game_ranges([Observation(t("12:00"), players=1, visits=1), Observation(t("12:20"), players=1, visits=1)])
    late = game_ranges([Observation(t("12:00", day=4), players=1, visits=1)])
    merged = merge_ranges(normal + late)
    assert merged[0][0] == t("11:40", day=3)  # its 24 h reference range
    total = sum((e - s for s, e in merged), timedelta())
    assert total < 10 * H  # not two days of history


def test_merge_disjoint_and_touching():
    a = (t("10:00"), t("10:10"))
    b = (t("10:10"), t("10:20"))  # touches a: closed ranges merge
    c = (t("11:00"), t("11:05"))
    d = (t("10:05"), t("10:07"))  # inside a
    assert merge_ranges([c, b, d, a]) == [(t("10:00"), t("10:20")), c]
    assert merge_ranges([]) == []
    with pytest.raises(ValueError):
        merge_ranges([(t("10:10"), t("10:00"))])


def test_history_filter():
    flt = history_filter("roblox", [3, 1, 3], [(t("10:00"), t("10:10")), (t("10:05"), t("10:20"))])
    assert flt == {"platform": "roblox", "id": {"$in": [Int64(1), Int64(3)]},
                   "$or": [{"ts": {"$gte": t("10:00"), "$lte": t("10:20")}}]}
    assert all(isinstance(i, Int64) for i in flt["id"]["$in"])
    assert history_filter("roblox", [], [(t("10:00"), t("10:10"))]) is None
    assert history_filter("roblox", [1], []) is None


# ------------------------------------------------------------------ projection references, games, hourly pipeline

D7 = timedelta(days=7)


def test_level_range_is_anchored_on_the_bucket_start():
    first = Observation(t("12:04:59"), players=1)
    last = Observation(t("12:27"), players=1)
    start, end = level_range(first, last, 21)
    assert (start, end) == (t("14:40", day=5), t("15:40", day=5))
    for ref_observed_at in (t("14:45", day=5), t("15:40", day=5)):  # bucket 12:00 - 21 h - 15 min .. 12:25 - 21 h + 15 min
        assert start <= bucket_start(ref_observed_at) <= end


def test_games_filter():
    assert games_filter({2: None, 1: None}) == {"platform": "roblox", "id": {"$in": [Int64(1), Int64(2)]}}
    assert games_filter([]) is None


def test_target_hours_are_the_distinct_hours_in_order():
    assert target_hours([t("13:05"), t("12:55"), t("12:00"), t("13:00")]) == [t("12:00"), t("13:00")]


def test_trailing_pipeline_bounds_come_from_python():
    pipeline = trailing_pipeline({5: None, 3: None}, [t("13:05"), t("12:55")])
    match = pipeline[0]["$match"]
    assert match == {"platform": "roblox", "id": {"$in": [Int64(3), Int64(5)]},
                     "hour_ts": {"$gte": t("12:00") - D7, "$lt": t("13:00")}}
    windows = pipeline[1]["$project"]["target"]["$filter"]["input"]
    assert windows == [{"h": t("12:00"), "lo": t("12:00") - D7}, {"h": t("13:00"), "lo": t("13:00") - D7}]
    assert [list(stage)[0] for stage in pipeline] == ["$match", "$project", "$unwind", "$group"]
    assert set(pipeline[3]["$group"]) == {"_id", "n_hours", "level_sum", "votes"}


def test_trailing_pipeline_none_without_games_or_hours():
    assert trailing_pipeline([], [t("12:00")]) is None
    assert trailing_pipeline([1], []) is None
