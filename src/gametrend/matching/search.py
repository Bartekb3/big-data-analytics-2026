"""Roblox search (omni-search): answer parsing (pure) and the HTTP call (thin I/O).

The mock API and the real API take the same request; only the base URL differs (config.Settings.api_url).
Rules: architecture/matching/README.md#data-source-the-mock-api.
"""

import time
from dataclasses import dataclass

import requests

from . import config


class SearchError(Exception):
    """A search call failed (non-200 answer, network error, unreadable body): the run is aborted."""


@dataclass(frozen=True)
class Hit:
    roblox_id: int
    name: str
    url_path: str | None = None  # canonicalUrlPath, e.g. /games/<placeId>/<name>
    players: int | None = None  # playerCount of the search result; None when missing or not a count


def _count(value) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else None


def parse_hits(body) -> list[Hit]:
    """Games of an omni-search answer, in answer order, each universeId once."""
    if not isinstance(body, dict) or not isinstance(body.get("searchResults"), list):
        raise SearchError("search answer without a searchResults list")
    hits, seen = [], set()
    for group in body["searchResults"]:
        if not isinstance(group, dict) or group.get("contentGroupType") != "Game":
            continue
        for item in group.get("contents") or []:
            uid, name = item.get("universeId"), item.get("name")
            if not isinstance(uid, int) or isinstance(uid, bool) or not name or uid in seen:
                continue
            seen.add(uid)
            hits.append(Hit(roblox_id=uid, name=name, url_path=item.get("canonicalUrlPath") or None,
                            players=_count(item.get("playerCount"))))
    return hits


class HttpSearcher:
    """One GET per query, at most one request per `pace` seconds; any failure raises SearchError."""

    def __init__(self, url: str, session=None, pace: float = config.SEARCH_PACE_S, sleep=time.sleep,
                 monotonic=time.monotonic):
        self.url = url
        self.session = session or _new_session()
        self.pace = pace
        self._sleep = sleep
        self._monotonic = monotonic
        self._last: float | None = None

    def search(self, query: str) -> list[Hit]:
        if self._last is not None:
            self._sleep(max(0.0, self._last + self.pace - self._monotonic()))
        self._last = self._monotonic()
        try:
            r = self.session.get(self.url, params={"searchQuery": query, "pageType": "all"},
                                 timeout=config.HTTP_TIMEOUT_S)
        except requests.RequestException as e:
            raise SearchError(f"search {query!r}: {type(e).__name__}: {e}") from e
        if r.status_code != 200:
            reason = r.headers.get("X-Mock-Reason")
            raise SearchError(f"search {query!r}: HTTP {r.status_code}" + (f" ({reason})" if reason else ""))
        try:
            body = r.json()
        except ValueError as e:
            raise SearchError(f"search {query!r}: body is not JSON") from e
        try:
            return parse_hits(body)
        except SearchError as e:
            raise SearchError(f"search {query!r}: {e}") from e


def _new_session() -> requests.Session:
    s = requests.Session()
    s.headers["User-Agent"] = config.USER_AGENT
    return s
