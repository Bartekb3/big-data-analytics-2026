from datetime import timedelta

from gametrend.matching.candidates import SteamGame, data_now, select_candidates, to_steam_game

from .helpers import day


def test_data_now_is_the_latest_observation_and_none_without_data():
    assert data_now([day(2026, 11, 10), None, day(2026, 11, 11)]) == day(2026, 11, 11)
    assert data_now([]) is None
    assert data_now([None]) is None


def test_steam_game_needs_name_and_release_date():
    doc = {"platform": "steam", "id": 7, "name": "X", "released": day(2026, 10, 1), "description": "d"}
    assert to_steam_game(doc) == SteamGame(id=7, name="X", released=day(2026, 10, 1), description="d")
    assert to_steam_game({**doc, "description": None}).description is None
    assert to_steam_game({k: v for k, v in doc.items() if k != "released"}) is None
    assert to_steam_game({k: v for k, v in doc.items() if k != "name"}) is None
    assert to_steam_game({**doc, "name": ""}) is None


def test_candidates_released_in_the_90_days_before_now():
    now = day(2026, 11, 11) + timedelta(hours=17)
    games = [SteamGame(3, "edge", now - timedelta(days=90)),
             SteamGame(1, "recent", day(2026, 11, 1)),
             SteamGame(2, "too old", now - timedelta(days=90, seconds=1)),
             SteamGame(4, "future", now + timedelta(days=1))]
    assert [g.id for g in select_candidates(games, now)] == [1, 3]
