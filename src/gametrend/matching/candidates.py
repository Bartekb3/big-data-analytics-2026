"""Steam clone candidates and data time. Pure. Rules: architecture/matching/README.md."""

from dataclasses import dataclass
from datetime import datetime, timedelta

from . import config


@dataclass(frozen=True)
class SteamGame:
    id: int
    name: str
    released: datetime
    description: str | None = None


def data_now(observed: list[datetime | None]) -> datetime | None:
    """Data time: the latest `observed_at` seen in game_metrics (both platforms); None without data."""
    values = [v for v in observed if v is not None]
    return max(values) if values else None


def to_steam_game(doc: dict) -> SteamGame | None:
    """A `games` document of Steam -> SteamGame; None without `name` or `released` (missing is not zero)."""
    name, released = doc.get("name"), doc.get("released")
    if not name or released is None:
        return None
    return SteamGame(id=int(doc["id"]), name=name, released=released, description=doc.get("description"))


def select_candidates(games: list[SteamGame], now: datetime,
                      max_age: timedelta = config.CANDIDATE_MAX_AGE) -> list[SteamGame]:
    """Steam games released at most `max_age` before `now` (and not after it), ordered by id."""
    return sorted((g for g in games if now - max_age <= g.released <= now), key=lambda g: g.id)
