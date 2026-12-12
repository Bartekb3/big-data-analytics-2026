"""Row building of the dashboard views: ranking, ordering, matched games, saturation, freshness, model health.

Pure: MongoDB documents (plain dicts) in, rows out; no Streamlit, no MongoDB, no wall clock. Missing values stay
None and are shown as "unavailable" (architecture/contracts/conventions.md#missing-values).
Design: architecture/dashboard/README.md. Metric semantics: architecture/contracts/mongodb-collections.md.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta

from ..common.features import MODEL_PAIRS, PROJECTION_3H, PROJECTION_HORIZON
from ..common.history import HistoryPoint
from ..matching.candidates import select_candidates, to_steam_game
from ..speed.models import select_models
from . import config

UNAVAILABLE = "unavailable"
PLATFORMS = ("roblox", "steam")


# ---------------------------------------------------------------- formatting

def fmt_int(value) -> str:
    return UNAVAILABLE if value is None else f"{int(round(value)):,}"


def fmt_float(value, digits: int = 2) -> str:
    return UNAVAILABLE if value is None else f"{value:.{digits}f}"


def fmt_pct(value) -> str:
    return UNAVAILABLE if value is None else f"{value:+.1f} %"


def fmt_ts(value: datetime | None) -> str:
    return UNAVAILABLE if value is None else value.strftime("%Y-%m-%d %H:%M UTC")


def fmt_date(value: datetime | None) -> str:
    return UNAVAILABLE if value is None else value.strftime("%Y-%m-%d")


def fmt_age(value: timedelta | None) -> str:
    if value is None:
        return UNAVAILABLE
    minutes = int(value.total_seconds() // 60)
    if abs(minutes) < 120:
        return f"{minutes} min"
    if abs(minutes) < 48 * 60:
        return f"{minutes / 60:.1f} h"
    return f"{minutes / 1440:.1f} d"


def _desc_missing_last(value):
    """Sort key part: larger values first, None after every value."""
    return (value is None, -value if value is not None else 0)


# ---------------------------------------------------------------- freshness

@dataclass(frozen=True)
class Freshness:
    data_now: datetime | None                    # latest observed_at over both platforms
    latest: dict[str, datetime | None]           # per platform
    lag: dict[str, timedelta | None]             # per platform, behind data_now


def freshness(latest: dict[str, datetime | None]) -> Freshness:
    values = [v for v in latest.values() if v is not None]
    now = max(values) if values else None
    lag = {p: (now - v if v is not None and now is not None else None) for p, v in latest.items()}
    return Freshness(data_now=now, latest=dict(latest), lag=lag)


# ---------------------------------------------------------------- trending now

def current_docs(docs, data_now: datetime | None, window: timedelta = config.TRENDING_WINDOW) -> dict[int, dict]:
    """Per game: the latest game_metrics document with players observed in [data_now - window, data_now]."""
    if data_now is None:
        return {}
    out: dict[int, dict] = {}
    for d in docs:
        seen = d.get("observed_at")
        if d.get("players") is None or seen is None or not data_now - window <= seen <= data_now:
            continue
        gid = int(d["id"])
        best = out.get(gid)
        if best is None or (seen, d["ts"]) > (best["observed_at"], best["ts"]):
            out[gid] = d
    return out


@dataclass(frozen=True)
class TrendRow:
    id: int
    name: str | None
    genre: str | None
    players: int | None
    trend_score: float | None
    growth_1h: float | None
    growth_3h: float | None
    growth_24h: float | None
    projection_3h: float | None
    observed_at: datetime | None


def trend_rows(current: dict[int, dict], games: dict[int, dict]) -> list[TrendRow]:
    rows = []
    for gid, d in current.items():
        g = games.get(gid, {})
        rows.append(TrendRow(id=gid, name=g.get("name"), genre=g.get("genre_l1"), players=d.get("players"),
                             trend_score=d.get("trend_score"), growth_1h=d.get("growth_1h"),
                             growth_3h=d.get("growth_3h"), growth_24h=d.get("growth_24h"),
                             projection_3h=d.get("projection_3h"), observed_at=d.get("observed_at")))
    return rows


def genre_options(games: dict[int, dict]) -> list[str]:
    return sorted({g["genre_l1"] for g in games.values() if g.get("genre_l1")})


def rank_roblox(rows: list[TrendRow], genre: str | None = None, top: int = config.TOP_N) -> list[TrendRow]:
    """Games with a trend score first (descending), then the others by growth_1h (descending, missing last);
    ties by id. `genre` None keeps every game."""
    if genre is not None:
        rows = [r for r in rows if r.genre == genre]
    scored = sorted((r for r in rows if r.trend_score is not None), key=lambda r: (-r.trend_score, r.id))
    rest = sorted((r for r in rows if r.trend_score is None), key=lambda r: (*_desc_missing_last(r.growth_1h), r.id))
    return (scored + rest)[:top]


def rank_steam(rows: list[TrendRow], horizon: str = config.DEFAULT_STEAM_HORIZON,
               top: int = config.TOP_N) -> list[TrendRow]:
    """By the chosen growth (descending, missing last); ties by id."""
    if horizon not in config.STEAM_HORIZONS:
        raise ValueError(f"unknown horizon {horizon!r}")
    return sorted(rows, key=lambda r: (*_desc_missing_last(getattr(r, horizon)), r.id))[:top]


def trend_table(rows: list[TrendRow], platform: str) -> list[dict]:
    out = []
    for i, r in enumerate(rows, 1):
        row = {"#": i, "game": r.name or UNAVAILABLE, "players": fmt_int(r.players)}
        if platform == "roblox":
            row |= {"trend score": fmt_float(r.trend_score), "genre": r.genre or UNAVAILABLE}
        row |= {"growth 1h": fmt_pct(r.growth_1h), "growth 3h": fmt_pct(r.growth_3h),
                "growth 24h": fmt_pct(r.growth_24h), "projection +3h": fmt_int(r.projection_3h)}
        out.append(row)
    return out


# ---------------------------------------------------------------- game details

def projection_point(latest: dict | None) -> tuple[datetime, float] | None:
    """(ts + 3 h, projection_3h) of the latest 5-minute document; None without a projection."""
    if not latest or latest.get("projection_3h") is None:
        return None
    return latest["ts"] + PROJECTION_HORIZON, latest["projection_3h"]


def update_markers(points: list[HistoryPoint]) -> list[datetime]:
    """Times of the points whose `updated` differs from the previous known `updated` (points without it skipped)."""
    out, previous = [], None
    for p in points:
        if p.updated is None:
            continue
        if previous is not None and p.updated != previous:
            out.append(p.ts)
        previous = p.updated
    return out


def history_range(data_now: datetime, length: timedelta) -> tuple[datetime, datetime]:
    """[start, end) of the player chart: `length` back from the platform's data time, its latest bucket included."""
    return data_now - length, data_now + timedelta(seconds=1)


def last_with_players(points: list[HistoryPoint]) -> HistoryPoint | None:
    return next((p for p in reversed(points) if p.players is not None), None)


# ---------------------------------------------------------------- matched games and saturation

@dataclass(frozen=True)
class MatchedRow:
    roblox_id: int
    tracked: bool                   # has a document in games (details page, history)
    name: str | None
    players: int | None             # tracked: latest game_metrics players; untracked: search_players
    growth_3h: float | None
    created: datetime | None
    confidence: float | None
    metrics_ts: datetime | None     # tracked: ts of the latest document with players
    matched_at: datetime | None     # untracked: time of the single search reading


def matched_rows(matches: list[dict], roblox_games: dict[int, dict], latest: dict[int, dict],
                 exclude: int | None = None) -> list[MatchedRow]:
    """One row per matched Roblox id (of the bv_matches of one Steam game), latest players descending
    (missing last), then Roblox id."""
    rows: dict[int, MatchedRow] = {}
    for m in matches:
        rid = int(m["roblox_id"])
        if rid == exclude or rid in rows:
            continue
        game = roblox_games.get(rid)
        if game is not None:
            doc = latest.get(rid, {})
            rows[rid] = MatchedRow(rid, True, game.get("name") or m.get("roblox_name"), doc.get("players"),
                                   doc.get("growth_3h"), game.get("created"), m.get("confidence"),
                                   doc.get("ts"), None)
        else:
            rows[rid] = MatchedRow(rid, False, m.get("roblox_name"), m.get("search_players"), None, None,
                                   m.get("confidence"), None, m.get("matched_at"))
    return sorted(rows.values(), key=lambda r: (*_desc_missing_last(r.players), r.roblox_id))


def matched_table(rows: list[MatchedRow]) -> list[dict]:
    out = []
    for r in rows:
        out.append({"game": r.name or UNAVAILABLE, "players": fmt_int(r.players),
                    "growth 3h": fmt_pct(r.growth_3h) if r.tracked else UNAVAILABLE,
                    "created": fmt_date(r.created), "confidence": fmt_float(r.confidence),
                    "metrics at": fmt_ts(r.metrics_ts) if r.tracked
                    else f"single search reading at {fmt_ts(r.matched_at)}",
                    "tracked": r.tracked})
    return out


@dataclass(frozen=True)
class Saturation:
    matched: int            # distinct matched Roblox games
    known_players: int      # total of the known latest player counts
    without_players: int    # matched games without player data (not counted as zero)
    untracked: int          # matched games known only from the search result


def saturation(rows: list[MatchedRow]) -> Saturation:
    distinct = {r.roblox_id: r for r in rows}.values()
    known = [r.players for r in distinct if r.players is not None]
    return Saturation(matched=len(distinct), known_players=sum(known),
                      without_players=len(distinct) - len(known), untracked=sum(not r.tracked for r in distinct))


def matches_by_steam(matches: list[dict]) -> dict[int, list[dict]]:
    out: dict[int, list[dict]] = {}
    for m in matches:
        out.setdefault(int(m["steam_id"]), []).append(m)
    return out


def steam_ids_of(matches: list[dict], roblox_id: int) -> list[int]:
    """Steam games matched to a Roblox game, by id."""
    return sorted({int(m["steam_id"]) for m in matches if int(m["roblox_id"]) == roblox_id})


# ---------------------------------------------------------------- Steam opportunities

@dataclass(frozen=True)
class OpportunityRow:
    steam_id: int
    name: str
    released: datetime
    players: int | None
    growth_1h: float | None
    growth_3h: float | None
    growth_24h: float | None
    saturation: Saturation


def opportunity_rows(steam_games: list[dict], latest: dict[int, dict], by_steam: dict[int, list[dict]],
                     roblox_games: dict[int, dict], roblox_latest: dict[int, dict], data_now: datetime | None,
                     horizon: str = config.DEFAULT_STEAM_HORIZON) -> list[OpportunityRow]:
    """Steam clone candidates (released in the 90 days before the Steam data time, the matching rule) by the
    chosen growth (descending, missing last), then id."""
    if horizon not in config.STEAM_HORIZONS:
        raise ValueError(f"unknown horizon {horizon!r}")
    if data_now is None:
        return []
    games = [g for g in map(to_steam_game, steam_games) if g is not None]
    rows = []
    for g in select_candidates(games, data_now):
        doc = latest.get(g.id, {})
        sat = saturation(matched_rows(by_steam.get(g.id, []), roblox_games, roblox_latest))
        rows.append(OpportunityRow(g.id, g.name, g.released, doc.get("players"), doc.get("growth_1h"),
                                   doc.get("growth_3h"), doc.get("growth_24h"), sat))
    return sorted(rows, key=lambda r: (*_desc_missing_last(getattr(r, horizon)), r.steam_id))


def opportunity_table(rows: list[OpportunityRow]) -> list[dict]:
    return [{"game": r.name, "released": fmt_date(r.released), "players": fmt_int(r.players),
             "growth 1h": fmt_pct(r.growth_1h), "growth 3h": fmt_pct(r.growth_3h),
             "growth 24h": fmt_pct(r.growth_24h), "matched games": r.saturation.matched,
             "their players (known)": f"{r.saturation.known_players:,}",
             "without player data": r.saturation.without_players} for r in rows]


# ---------------------------------------------------------------- model health

@dataclass(frozen=True)
class ModelRow:
    model: str
    platform: str
    status: str                     # "<source> <trained_at>", "none" or "invalid (...)"
    source: str | None
    trained_at: datetime | None
    r2: float | None
    rmse: float | None
    n_eval: int | None


def model_rows(coeffs_docs: list[dict]) -> list[ModelRow]:
    """The model in use per (model, platform), by the selection rule (speed.models.select_models)."""
    selected = select_models(coeffs_docs)
    rows = []
    for model, platform in MODEL_PAIRS:
        m = selected.get(model, platform)
        doc = {}
        if m is not None:
            doc = next((d for d in coeffs_docs if d.get("model") == model and d.get("platform") == platform
                        and d.get("source") == m.source and d.get("trained_at") == m.trained_at), {})
        rows.append(ModelRow(model, platform, selected.labels.get((model, platform), "none"),
                             m.source if m else None, m.trained_at if m else None,
                             doc.get("r2"), doc.get("rmse"), doc.get("n_eval")))
    return rows


@dataclass(frozen=True)
class HealthRow:
    platform: str
    source: str
    evaluated_at: datetime
    mae_model: float | None
    mae_now: float | None
    mae_yesterday: float | None
    n: int | None
    in_use: bool                    # evaluation of the projection model that speed scores with


def health_rows(health_docs: list[dict], models: list[ModelRow]) -> list[HealthRow]:
    """Latest model_health document per platform and source; marks the one of the projection model in use."""
    in_use = {(m.platform, m.source, m.trained_at) for m in models if m.model == PROJECTION_3H and m.source}
    latest: dict[tuple[str, str], dict] = {}
    for d in health_docs:
        key = (d.get("platform"), d.get("source"))
        if d.get("evaluated_at") is None or None in key:
            continue
        if key not in latest or d["evaluated_at"] > latest[key]["evaluated_at"]:
            latest[key] = d
    rows = [HealthRow(p, s, d["evaluated_at"], d.get("mae_model"), d.get("mae_now"), d.get("mae_yesterday"),
                      d.get("n"), (p, s, d["evaluated_at"]) in in_use) for (p, s), d in latest.items()]
    return sorted(rows, key=lambda r: (r.platform, r.source != "retrain", r.source))


def model_table(rows: list[ModelRow], data_now: datetime | None) -> list[dict]:
    return [{"model": r.model, "platform": r.platform, "in use": r.status,
             "age (data time)": fmt_age(data_now - r.trained_at if data_now and r.trained_at else None),
             "r2": fmt_float(r.r2, 3), "rmse (players)": fmt_float(r.rmse, 1), "n eval": fmt_int(r.n_eval)}
            for r in rows]


def health_table(rows: list[HealthRow], data_now: datetime | None) -> list[dict]:
    return [{"platform": r.platform, "source": r.source, "in use": "yes" if r.in_use else "no",
             "evaluated": fmt_ts(r.evaluated_at),
             "age (data time)": fmt_age(data_now - r.evaluated_at if data_now else None),
             "MAE model": fmt_float(r.mae_model, 1), "MAE same as now": fmt_float(r.mae_now, 1),
             "MAE same time yesterday": fmt_float(r.mae_yesterday, 1), "n": fmt_int(r.n)} for r in rows]
