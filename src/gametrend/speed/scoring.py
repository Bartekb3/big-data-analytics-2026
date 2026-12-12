"""Per micro-batch reduction and scoring (architecture/speed/README.md, Buckets and Scoring).

Pure functions: events of one micro-batch plus what was read from MongoDB in, updates out.
Metric semantics come from gametrend.common.metrics, so speed and batch compute them identically; model
features and prediction from gametrend.common.features, so speed scores with the features ml trains on.
"""

import json
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone

from ..common.features import (EXPECTED_PLAYERS, PROJECTION_3H, ObservationRefs, Trailing,
                               expected_players_features, predict, projection, projection_features,
                               trailing_from_parts, trend_score)
from ..common.metrics import (Observation, bucket_start, growths, hour_start, last_with_visits, latest_per_bucket,
                              visit_deltas)
from .models import Model, ModelSet
from .parse import MetaEvent, PlayerEvent, VotesEvent

GameKey = tuple[str, int]


@dataclass(frozen=True)
class PlayerUpdate:
    """The player data of one bucket of one game, with its derived fields (absent ones missing)."""

    event: PlayerEvent
    bucket: datetime
    new_visits: int | None = None
    growths: dict = field(default_factory=dict)
    scores: dict = field(default_factory=dict)  # trend_score, projection_3h when present


NO_TRAILING = trailing_from_parts(0, None, None, None)  # no hourly documents in the window: cold start


@dataclass(frozen=True)
class GameContext:
    """What the model scores of one game need besides its observations. A missing model or value is None."""

    expected: Model | None = None      # expected_players (Roblox)
    projection: Model | None = None    # projection_3h of the game's platform
    created: datetime | None = None
    genre_l1: str | None = None
    trailing: dict = field(default_factory=dict)  # hour -> Trailing; a missing hour has no hourly documents


def _none_lowest(value):
    return (0, 0) if value is None else (1, value)


def _full_rank(e: PlayerEvent):
    return (e.observed_at, _none_lowest(e.players), _none_lowest(e.visits), _none_lowest(e.favorites),
            _none_lowest(e.updated))


def to_observation(e: PlayerEvent) -> Observation:
    return Observation(e.observed_at, players=e.players, visits=e.visits)


def doc_to_observation(doc: dict) -> Observation | None:
    """A `game_metrics` document -> Observation; None for a document without player data (votes only)."""
    observed_at = doc.get("observed_at")
    if observed_at is None:
        return None
    if isinstance(observed_at, datetime) and observed_at.tzinfo is None:
        raise ValueError("naive observed_at from MongoDB: open the client with tz_aware=True")
    players = doc.get("players")
    visits = doc.get("visits")
    return Observation(observed_at.astimezone(timezone.utc),
                       players=None if players is None else int(players),
                       visits=None if visits is None else int(visits))


def reduce_players(events) -> dict[GameKey, list[tuple[Observation, PlayerEvent]]]:
    """One player event per game and 5-minute bucket (common `latest_per_bucket` rule), in time order.

    An exact tie on the contract's rule (observed_at, players, visits) is decided by favorites, then
    updated, so the result never depends on arrival order.
    """
    by_game: dict[GameKey, list[PlayerEvent]] = defaultdict(list)
    for e in events:
        by_game[(e.platform, e.id)].append(e)
    out = {}
    for key, evs in by_game.items():
        evs = sorted(evs, key=_full_rank, reverse=True)  # latest_per_bucket keeps the first of equal rank
        obs = [to_observation(e) for e in evs]
        origin = {id(o): e for o, e in zip(obs, evs)}
        out[key] = [(o, origin[id(o)]) for o in latest_per_bucket(obs)]
    return out


def reduce_votes(events) -> list[VotesEvent]:
    """One votes event per game and bucket: the latest observed_at; a tie goes to higher up, then down."""
    best: dict[tuple, VotesEvent] = {}
    for e in events:
        key = (e.platform, e.id, bucket_start(e.observed_at))
        cur = best.get(key)
        if cur is None or (e.observed_at, e.up, e.down) > (cur.observed_at, cur.up, cur.down):
            best[key] = e
    return [best[k] for k in sorted(best)]


def _meta_rank(e: MetaEvent):
    return e.observed_at, json.dumps(e.fields, sort_keys=True, default=str)


def reduce_metas(events) -> list[MetaEvent]:
    """One meta event per game: the latest observed_at; a tie goes to the larger serialized content."""
    best: dict[GameKey, MetaEvent] = {}
    for e in events:
        key = (e.platform, e.id)
        cur = best.get(key)
        if cur is None or _meta_rank(e) > _meta_rank(cur):
            best[key] = e
    return [best[k] for k in sorted(best)]


def model_scores(bucket: datetime, players: int | None, refs: ObservationRefs, ctx: GameContext) -> dict:
    """`trend_score` and `projection_3h` of one bucket; a field is left out where the contract says absent
    (no model, no `players`, no `created`, cold start, a missing projection reference)."""
    out = {}
    if ctx.projection is not None:
        f = projection_features(bucket, players, refs.refs(bucket))
        if f is not None:
            out["projection_3h"] = projection(predict(ctx.projection.coeffs, f))
    if ctx.expected is not None and players is not None:
        trailing = ctx.trailing.get(hour_start(bucket), NO_TRAILING)
        f = expected_players_features(bucket, ctx.created, ctx.genre_l1, ctx.expected.genre_levels, trailing)
        if f is not None:
            out["trend_score"] = trend_score(players, predict(ctx.expected.coeffs, f))
    return out


def score_game(chosen: list[tuple[Observation, PlayerEvent]], history,
               ctx: GameContext = GameContext()) -> list[PlayerUpdate]:
    """`new_visits`, growth and the model scores for the micro-batch buckets of one game, as one chain.

    `chosen`: output of `reduce_players` for the game. `history`: Observations of the game read from
    MongoDB (any order; may include versions of the micro-batch's own buckets). `ctx`: models and features.
    """
    if not chosen:
        return []
    history = latest_per_bucket(history)
    buckets = [o for o, _ in chosen]
    first = buckets[0].bucket
    previous = last_with_visits([h for h in history if h.bucket < first])
    deltas = visit_deltas(buckets, previous)
    merged = latest_per_bucket(history + buckets)  # a newer version of a bucket wins
    gs = growths(buckets, merged)
    refs = ObservationRefs(merged)  # projection references from the same history as growth
    return [PlayerUpdate(e, o.bucket, new_visits=d, growths=g, scores=model_scores(o.bucket, o.players, refs, ctx))
            for (o, e), d, g in zip(chosen, deltas, gs)]


def history_by_game(docs) -> dict[GameKey, list[Observation]]:
    out: dict[GameKey, list[Observation]] = defaultdict(list)
    for doc in docs:
        obs = doc_to_observation(doc)
        if obs is not None:
            out[(doc["platform"], int(doc["id"]))].append(obs)
    return out


def games_by_id(docs) -> dict[int, dict]:
    """`games` documents (Roblox) -> id -> {created, genre_l1} (missing ones absent)."""
    out = {}
    for doc in docs:
        created = doc.get("created")
        if isinstance(created, datetime) and created.tzinfo is None:
            raise ValueError("naive created from MongoDB: open the client with tz_aware=True")
        out[int(doc["id"])] = {k: doc[k] for k in ("created", "genre_l1") if doc.get(k) is not None}
    return out


def _count(value, name: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{name} from game_metrics_hourly must be an integer, got {value!r}")
    return int(value)


def trailing_by_game(rows) -> dict[int, dict[datetime, Trailing]]:
    """Rows of `windows.trailing_pipeline` -> id -> hour -> Trailing, through the common function."""
    out: dict[int, dict[datetime, Trailing]] = defaultdict(dict)
    for row in rows:
        key = row["_id"]
        hour = key["hour"]
        if hour.tzinfo is None:
            raise ValueError("naive hour from MongoDB: open the client with tz_aware=True")
        votes = row.get("votes") or {}
        usable = votes.get("at") is not None
        up = _count(votes.get("up"), "up") if usable else None
        down = _count(votes.get("down"), "down") if usable else None
        out[int(key["id"])][hour.astimezone(timezone.utc)] = trailing_from_parts(
            int(row["n_hours"]), row.get("level_sum"), up, down)
    return dict(out)


def game_contexts(keys, models: ModelSet, games: dict[int, dict],
                  trailing: dict[int, dict]) -> dict[GameKey, GameContext]:
    """Per game of the micro-batch: its platform's models and, for Roblox, its `games` values and trailing."""
    out = {}
    for platform, gid in keys:
        proj = models.get(PROJECTION_3H, platform)
        if platform == "roblox":
            g = games.get(gid, {})
            out[(platform, gid)] = GameContext(models.get(EXPECTED_PLAYERS, platform), proj, g.get("created"),
                                               g.get("genre_l1"), trailing.get(gid, {}))
        else:
            out[(platform, gid)] = GameContext(projection=proj)
    return out


def score_players(reduced: dict[GameKey, list], history: dict[GameKey, list[Observation]],
                  contexts: dict[GameKey, GameContext] | None = None) -> list[PlayerUpdate]:
    contexts = contexts or {}
    updates = []
    for key in sorted(reduced):
        updates.extend(score_game(reduced[key], history.get(key, []), contexts.get(key, GameContext())))
    return updates
