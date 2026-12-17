"""Raw collector records (architecture/collector/README.md, Raw record) for the ml dataset tests."""

import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

RESPONSES = Path(__file__).resolve().parents[2] / "api_test" / "responses"
T0 = datetime(2026, 11, 6, 20, tzinfo=timezone.utc)


def load(name: str):
    return json.loads((RESPONSES / f"{name}_response.json").read_text(encoding="utf-8"))


def iso(ts: datetime) -> str:
    return ts.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def record(feed: str, at: datetime, body, url: str = "https://example.test/", status: int = 200) -> dict:
    return {"feed": feed, "requested_at": iso(at), "received_at": iso(at + timedelta(milliseconds=200)),
            "url": url, "elapsed_ms": 200, "status": status, "body": body}


def roblox_item(gid: int, playing: int, visits: int, name: str = "Game", genre: str = "RPG") -> dict:
    return {"id": gid, "playing": playing, "visits": visits, "favoritedCount": 7,
            "updated": "2026-11-01T08:00:00Z", "name": name, "genre_l1": genre,
            "created": "2020-01-01T00:00:00Z"}


def roblox_games(at: datetime, items: list[dict]) -> dict:
    return record("roblox_games", at, {"data": items}, "https://games.roblox.com/v1/games?universeIds=1")


def roblox_votes(at: datetime, gid: int, up: int, down: int) -> dict:
    return record("roblox_votes", at, {"data": [{"id": gid, "upVotes": up, "downVotes": down}]},
                  "https://games.roblox.com/v1/games/votes?universeIds=1")


def steam_players(at: datetime, appid: int, players: int) -> dict:
    return record("steam_players", at, {"response": {"player_count": players, "result": 1}},
                  f"https://api.steampowered.com/ISteamUserStats/GetNumberOfCurrentPlayers/v1/?appid={appid}")


def steam_appdetails(at: datetime, appid: int, name: str, genres: list[str]) -> dict:
    body = {str(appid): {"success": True, "data": {
        "name": name, "genres": [{"id": str(i), "description": g} for i, g in enumerate(genres)],
        "release_date": {"coming_soon": False, "date": "3 Mar, 2025"}, "short_description": "about"}}}
    return record("steam_appdetails", at, body,
                  f"https://store.steampowered.com/api/appdetails?appids={appid}")


def synthetic_archive(hours: int = 10, seed: int = 7) -> list[tuple[str, dict]]:
    """(feed, record) over `hours` from T0 (crossing midnight): two Roblox games with irregular polling,
    a gap over 1 h, a visit counter reset and votes; one Steam game; metadata that changes once."""
    rng = random.Random(seed)
    end = T0 + timedelta(hours=hours)
    out = []
    for gid, gap in ((101, None), (102, (T0 + timedelta(hours=3, minutes=40), T0 + timedelta(hours=5, minutes=10)))):
        at, visits = T0 + timedelta(seconds=rng.randint(0, 300)), 1000 * gid
        while at < end:
            if gap is None or not gap[0] <= at < gap[1]:
                visits += rng.randint(0, 50)
                if rng.random() < 0.02:
                    visits = 10  # counter reset
                name = "Old name" if at < T0 + timedelta(hours=4) else "New name"
                out.append(("roblox_games", roblox_games(at, [roblox_item(gid, rng.randint(0, 900), visits, name)])))
                if rng.random() < 0.3:
                    out.append(("roblox_votes", roblox_votes(at, gid, rng.randint(1, 99), rng.randint(1, 99))))
            at += timedelta(seconds=rng.randint(30, 1500))
    at = T0
    while at < end:
        out.append(("steam_players", steam_players(at, 730, rng.randint(1000, 5000))))
        at += timedelta(minutes=5)
    out.append(("steam_appdetails", steam_appdetails(T0 + timedelta(minutes=1), 730, "CS", ["Action", "Free To Play"])))
    out.sort(key=lambda fr: fr[1]["requested_at"])
    return out


def by_hour(records: list[tuple[str, dict]]):
    """read_hour for dataset.build: records filed under the hour of their requested_at, like the collector."""
    from gametrend.common.kafka_contract import parse_utc
    from gametrend.common.metrics import hour_start

    table: dict = {}
    for feed, rec in records:
        table.setdefault(hour_start(parse_utc(rec["requested_at"])), []).append((feed, rec))
    return lambda h: list(table.get(h, []))
