"""Scoring of Steam -> Roblox pairs: tracked / untracked hits, date rule, title and description scores. Pure.

Rules: architecture/matching/README.md (Tracked and untracked hits, Scoring).
"""

from dataclasses import dataclass
from datetime import datetime

from sklearn.feature_extraction.text import TfidfVectorizer

from .candidates import SteamGame
from .search import Hit
from .titles import title_score


@dataclass(frozen=True)
class RobloxGame:
    """A Roblox game present in `games` (a tracked hit)."""
    id: int
    description: str | None = None
    created: datetime | None = None


def to_roblox_game(doc: dict) -> RobloxGame:
    return RobloxGame(id=int(doc["id"]), description=doc.get("description"), created=doc.get("created"))


@dataclass(frozen=True)
class Pair:
    steam: SteamGame
    hit: Hit
    tracked: bool
    title_score: float
    confidence: float
    desc_score: float | None = None  # None: a description was empty (always for untracked hits)
    roblox: RobloxGame | None = None  # set for tracked hits

    @property
    def key(self) -> tuple[int, int]:
        return self.steam.id, self.hit.roblox_id


def _text(value: str | None) -> str | None:
    return value if value and value.strip() else None


class DescriptionModel:
    """TF-IDF fitted on the given descriptions; similarity is the cosine of two of them."""

    def __init__(self, corpus: list[str]):
        texts = sorted({t for t in corpus if _text(t)})
        self._rows: dict[str, int] = {}
        self._matrix = None
        if not texts:
            return
        vectorizer = TfidfVectorizer(stop_words="english")
        try:
            self._matrix = vectorizer.fit_transform(texts)  # rows L2-normalised: dot product = cosine
        except ValueError:  # only stop words: no vocabulary
            return
        self._rows = {t: i for i, t in enumerate(texts)}

    def similarity(self, a: str | None, b: str | None) -> float | None:
        """Cosine similarity 0..1; None when either description is empty."""
        a, b = _text(a), _text(b)
        if a is None or b is None:
            return None
        if self._matrix is None or a not in self._rows or b not in self._rows:
            return 0.0
        value = self._matrix[self._rows[a]].multiply(self._matrix[self._rows[b]]).sum()
        return min(1.0, max(0.0, float(value)))


def confidence(title: float, desc: float | None) -> float:
    return title if desc is None else 0.5 * title + 0.5 * desc


def date_rule_passes(steam: SteamGame, roblox: RobloxGame) -> bool:
    """A tracked hit must be created after the Steam release; not applicable without `created`."""
    return roblox.created is None or roblox.created > steam.released


@dataclass
class Scored:
    pairs: list[Pair]
    dropped_by_date: int  # tracked hits created before the Steam release


def score_pairs(candidates: list[SteamGame], hits: dict[int, list[Hit]],
                roblox_games: dict[int, RobloxGame]) -> Scored:
    """Every (candidate, search hit) pair with its scores, without a threshold.

    `hits`: search hits per Steam id; `roblox_games`: the hits found in `games` (tracked hits).
    TF-IDF is fitted on the descriptions of the candidates and of their tracked hits.
    """
    tracked_ids = {h.roblox_id for c in candidates for h in hits.get(c.id, []) if h.roblox_id in roblox_games}
    model = DescriptionModel([c.description for c in candidates if c.description]
                             + [roblox_games[i].description for i in tracked_ids if roblox_games[i].description])
    pairs, dropped = [], 0
    for c in candidates:
        for h in hits.get(c.id, []):
            roblox = roblox_games.get(h.roblox_id)
            if roblox is not None and not date_rule_passes(c, roblox):
                dropped += 1
                continue
            title = title_score(c.name, h.name)
            desc = model.similarity(c.description, roblox.description) if roblox is not None else None
            pairs.append(Pair(steam=c, hit=h, tracked=roblox is not None, title_score=title,
                              confidence=confidence(title, desc), desc_score=desc, roblox=roblox))
    return Scored(pairs=pairs, dropped_by_date=dropped)


def above_threshold(pairs: list[Pair], thresholds) -> list[Pair]:
    """Pairs at or above the threshold of their group (`thresholds.of(tracked)`, config.Thresholds)."""
    return [p for p in pairs if p.confidence >= thresholds.of(p.tracked)]
