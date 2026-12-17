"""Fixtures of the matching tests: recorded API payloads from api_test/responses and fakes."""

import json
from datetime import datetime, timezone
from pathlib import Path

from gametrend.matching.candidates import SteamGame
from gametrend.matching.scoring import RobloxGame
from gametrend.matching.search import parse_hits

RESPONSES = Path(__file__).resolve().parents[2] / "api_test" / "responses"


def load(name: str):
    return json.loads((RESPONSES / name).read_text(encoding="utf-8"))


def utc(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(timezone.utc)


def day(y: int, m: int, d: int) -> datetime:
    return datetime(y, m, d, tzinfo=timezone.utc)


def search_hits():
    """Hits of the recorded search answer (a 'Grow a Garden'-like query, 40 games)."""
    return parse_hits(load("roblox_search_response.json"))


def roblox_games() -> dict[int, RobloxGame]:
    """Roblox games of the recorded /v1/games answer, as `games` holds them (description, created)."""
    return {g["id"]: RobloxGame(id=g["id"], description=g["description"], created=utc(g["created"]))
            for g in load("roblox_games_response.json")["data"]}


def repo_steam_game() -> SteamGame:
    """R.E.P.O. from the recorded appdetails answer (released 2025-02-26)."""
    (appid, entry), = load("steam_appdetails_response.json").items()
    d = entry["data"]
    return SteamGame(id=int(appid), name=d["name"], released=day(2025, 2, 26), description=d["short_description"])


GARDEN = SteamGame(id=111, name="Grow a Garden", released=day(2025, 1, 10),
                   description="Grow your very own garden: plant seeds, water crops and sell your fruit and vegetables.")


class FakeSearcher:
    def __init__(self, answers: dict[str, list], fail_on: str | None = None):
        self.answers = answers
        self.fail_on = fail_on
        self.queries = []

    def search(self, query):
        from gametrend.matching.search import SearchError
        self.queries.append(query)
        if query == self.fail_on:
            raise SearchError(f"search {query!r}: HTTP 503 (end)")
        return self.answers.get(query, [])


class FakeStore:
    def __init__(self, observed, steam, roblox):
        self.observed = observed
        self.steam = steam
        self.roblox = roblox
        self.replaced = None
        self.asked_roblox = None

    def latest_observed(self):
        return self.observed

    def steam_games(self):
        return self.steam

    def roblox_games(self, ids):
        self.asked_roblox = sorted(set(ids))
        return [d for d in self.roblox if d["id"] in set(ids)]

    def replace_matches(self, docs):
        self.replaced = docs
        return 0
