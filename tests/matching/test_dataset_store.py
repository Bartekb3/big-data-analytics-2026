from datetime import timedelta

import pandas as pd
import pytest

from gametrend.matching.config import settings_from_env
from gametrend.matching.dataset_store import DatasetStore
from gametrend.matching.run import collect

from .helpers import FakeSearcher, day, load, search_hits

NOW = day(2026, 11, 11) + timedelta(hours=16, minutes=59)
GARDEN_ID = 7436755782


def _write(tmp_path, games: list[dict], observed: list):
    pd.DataFrame(games).to_parquet(tmp_path / "games.parquet")
    pd.DataFrame({"observed_at": pd.to_datetime(observed, utc=True)}).to_parquet(tmp_path / "buckets_5m.parquet")


def _games():
    garden = next(g for g in load("roblox_games_response.json")["data"] if g["id"] == GARDEN_ID)
    return [
        {"platform": "steam", "id": 1, "name": "Grow a Garden", "description": "Grow your garden.",
         "released": pd.Timestamp(NOW - timedelta(days=30)), "created": pd.NaT},
        {"platform": "steam", "id": 2, "name": "No Release", "description": None,
         "released": pd.NaT, "created": pd.NaT},
        {"platform": "roblox", "id": GARDEN_ID, "name": garden["name"], "description": garden["description"],
         "released": pd.NaT, "created": pd.Timestamp(NOW - timedelta(days=1))},
        {"platform": "roblox", "id": 5, "name": "Other", "description": None,
         "released": pd.NaT, "created": pd.Timestamp(NOW - timedelta(days=400))},
    ]


def test_reads_games_like_mongo_and_leaves_missing_values_out(tmp_path):
    _write(tmp_path, _games(), [NOW - timedelta(minutes=5), NOW])
    store = DatasetStore(tmp_path)
    assert store.latest_observed() == [NOW]
    steam = {d["id"]: d for d in store.steam_games()}
    assert steam[1]["released"] == NOW - timedelta(days=30) and steam[1]["released"].tzinfo is not None
    assert steam[2] == {"id": 2, "name": "No Release"}  # NaT / None are absent, never zero or ""
    assert [d["id"] for d in store.roblox_games([GARDEN_ID, 999])] == [GARDEN_ID]
    assert store.roblox_games([5]) == [{"id": 5, "created": NOW - timedelta(days=400)}]


def test_collect_on_the_dataset_matches_the_mongo_path(tmp_path):
    _write(tmp_path, _games(), [NOW])
    searcher = FakeSearcher({"Grow a Garden": search_hits()})
    c = collect(DatasetStore(tmp_path), searcher)
    assert c.now == NOW
    assert [g.id for g in c.candidates] == [1]  # the game without a release date is no candidate
    assert len(c.scored.pairs) == 40 and sum(p.tracked for p in c.scored.pairs) == 1


def test_missing_files_and_empty_buckets(tmp_path):
    with pytest.raises(FileNotFoundError, match="build_dataset"):
        DatasetStore(tmp_path)
    _write(tmp_path, _games(), [])
    assert DatasetStore(tmp_path).latest_observed() == []


def test_settings_without_mongo_uri_only_when_not_required():
    assert settings_from_env({}, require_mongo=False).mongo_uri == ""
    with pytest.raises(ValueError, match="MONGO_URI"):
        settings_from_env({})
