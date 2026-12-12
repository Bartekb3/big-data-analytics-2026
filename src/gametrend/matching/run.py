"""One matching run: candidates, searches, scoring, and the bv_matches rebuild (or the labelling export).

Orchestration only; logic is in candidates.py, scoring.py and export.py. Design: architecture/matching/README.md.
"""

from dataclasses import dataclass
from datetime import datetime

from .candidates import SteamGame, data_now, select_candidates, to_steam_game
from .scoring import Scored, above_threshold, score_pairs, to_roblox_game
from .search import Hit, SearchError
from .store import match_document


class MatchingError(Exception):
    """The run cannot produce a meaningful result; bv_matches stay unchanged."""


@dataclass
class Collected:
    now: datetime
    candidates: list[SteamGame]
    hits: dict[int, list[Hit]]  # search hits per Steam id
    scored: Scored

    @property
    def with_hits(self) -> list[SteamGame]:
        return [c for c in self.candidates if self.hits.get(c.id)]

    @property
    def without_hits(self) -> list[SteamGame]:
        return [c for c in self.candidates if not self.hits.get(c.id)]

    def summary(self) -> str:
        pairs = self.scored.pairs
        tracked = sum(p.tracked for p in pairs)
        return (f"now={self.now.isoformat()} candidates={len(self.candidates)} "
                f"(with hits {len(self.with_hits)}, empty {len(self.without_hits)}) "
                f"hits={sum(len(h) for h in self.hits.values())} dropped_by_date={self.scored.dropped_by_date} "
                f"pairs={len(pairs)} (tracked {tracked}, untracked {len(pairs) - tracked})")


def collect(store, searcher) -> Collected:
    """Read MongoDB, search every candidate, score every pair. Raises SearchError / MatchingError."""
    now = data_now(store.latest_observed())
    if now is None:
        raise MatchingError("game_metrics has no observation: no data time (are ingestion and speed running?)")
    games = [g for g in (to_steam_game(d) for d in store.steam_games()) if g is not None]
    candidates = select_candidates(games, now)
    if not candidates:
        raise MatchingError(f"no Steam game in games released in the 90 days before {now.isoformat()}")
    hits = {c.id: searcher.search(c.name) for c in candidates}
    if not any(hits.values()):
        raise MatchingError("every search returned nothing: is the mock's replay time inside the search window?")
    roblox = {g.id: g for g in map(to_roblox_game, store.roblox_games(
        [h.roblox_id for hs in hits.values() for h in hs]))}
    return Collected(now=now, candidates=candidates, hits=hits, scored=score_pairs(candidates, hits, roblox))


@dataclass
class RunReport:
    collected: Collected
    stored: int
    deleted: int
    thresholds: object  # config.Thresholds
    stored_tracked: int = 0

    def format(self) -> str:
        return (f"{self.collected.summary()} stored={self.stored} (tracked {self.stored_tracked} at confidence >= "
                f"{self.thresholds.tracked}, untracked {self.stored - self.stored_tracked} at >= "
                f"{self.thresholds.untracked}) deleted={self.deleted}")


def run_matching(store, searcher, thresholds) -> RunReport:
    """A full run; bv_matches change only when every search succeeded."""
    collected = collect(store, searcher)
    matches = above_threshold(collected.scored.pairs, thresholds)
    deleted = store.replace_matches([match_document(p, collected.now) for p in matches])
    return RunReport(collected=collected, stored=len(matches), deleted=deleted, thresholds=thresholds,
                     stored_tracked=sum(p.tracked for p in matches))


__all__ = ["Collected", "MatchingError", "RunReport", "SearchError", "collect", "run_matching"]
