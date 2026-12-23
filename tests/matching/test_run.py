from datetime import timedelta

import pytest

from gametrend.matching.config import Thresholds
from gametrend.matching.run import MatchingError, collect, run_matching
from gametrend.matching.search import SearchError

from .helpers import FakeSearcher, FakeStore, day, load, search_hits

NOW = day(2026, 11, 11) + timedelta(hours=17)
STEAM = [
    {"platform": "steam", "id": 1, "name": "Grow a Garden", "released": NOW - timedelta(days=30),
     "description": "Grow your garden, plant seeds and sell fruit."},
    {"platform": "steam", "id": 2, "name": "Unsearched Hit", "released": NOW - timedelta(days=5)},
    {"platform": "steam", "id": 3, "name": "Old Chart Game", "released": day(2020, 1, 1)},
    {"platform": "steam", "id": 4, "name": "No Release Date"},
]
# Grow a Garden as `games` holds it, created after the candidate's release so the date rule passes
ROBLOX = [{"platform": "roblox", "id": g["id"], "description": g["description"], "created": NOW - timedelta(days=1)}
          for g in load("roblox_games_response.json")["data"] if g["id"] == 7436755782]


def _store(observed=(NOW - timedelta(minutes=3), None, NOW)):
    return FakeStore(list(observed), STEAM, ROBLOX)


def test_collect_uses_data_time_and_splits_candidates_by_search_result():
    searcher = FakeSearcher({"Grow a Garden": search_hits()})
    store = _store()
    c = collect(store, searcher)
    assert c.now == NOW
    assert [g.id for g in c.candidates] == [1, 2]  # old and undated games are no candidates
    assert searcher.queries == ["Grow a Garden", "Unsearched Hit"]
    assert [g.id for g in c.with_hits] == [1] and [g.id for g in c.without_hits] == [2]
    assert len(c.scored.pairs) == 40 and sum(p.tracked for p in c.scored.pairs) == 1
    assert len(store.asked_roblox) == 40
    assert "with hits 1, empty 1" in c.summary()


def test_run_stores_pairs_at_or_above_the_threshold_with_data_time():
    store = _store()
    report = run_matching(store, FakeSearcher({"Grow a Garden": search_hits()}), Thresholds(tracked=0.0, untracked=0.8))
    assert report.stored == len(store.replaced) > 0
    assert all(d["matched_at"] == NOW for d in store.replaced)
    assert report.stored_tracked == 1  # the one tracked hit passes its own (zero) threshold
    tracked_id = next(p.hit.roblox_id for p in collect(_store(), FakeSearcher({"Grow a Garden": search_hits()})).scored.pairs
                      if p.tracked)
    assert all(d["confidence"] >= 0.8 for d in store.replaced if d["roblox_id"] != tracked_id)
    assert "tracked 1 at confidence >= 0.0" in report.format()


def test_failed_search_aborts_without_writing():
    store = _store()
    with pytest.raises(SearchError):
        run_matching(store, FakeSearcher({"Grow a Garden": search_hits()}, fail_on="Unsearched Hit"), Thresholds())
    assert store.replaced is None


def test_no_data_time_aborts():
    store = _store(observed=[None])
    with pytest.raises(MatchingError, match="game_metrics"):
        run_matching(store, FakeSearcher({}), Thresholds())
    assert store.replaced is None


def test_no_candidate_aborts():
    store = FakeStore([NOW], [STEAM[2]], [])
    with pytest.raises(MatchingError, match="no Steam game"):
        run_matching(store, FakeSearcher({}), Thresholds())


def test_all_searches_empty_aborts_instead_of_deleting_every_match():
    store = _store()
    with pytest.raises(MatchingError, match="search window"):
        run_matching(store, FakeSearcher({}), Thresholds())
    assert store.replaced is None
