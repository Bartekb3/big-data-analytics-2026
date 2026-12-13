"""Row building of the dashboard views: ranking, ordering, matched games, saturation, freshness, model health.

Pure: MongoDB documents (plain dicts) in, rows out; no Streamlit, no MongoDB, no wall clock. Missing values stay
None: tables keep them as None (app.py shows the cell as "unavailable"), the fmt_* helpers return "unavailable"
(architecture/contracts/conventions.md#missing-values).
Design: architecture/dashboard/README.md. Metric semantics: architecture/contracts/mongodb-collections.md.
"""

from dataclasses import dataclass
from datetime import date, datetime, timedelta

from ..common.features import MODEL_PAIRS, PROJECTION_3H, PROJECTION_HORIZON
from ..common.history import HistoryPoint
from ..matching.candidates import select_candidates, to_steam_game
from ..speed.models import select_models
from . import config

UNAVAILABLE = "unavailable"
PLATFORMS = ("roblox", "steam")
OPEN = "Open"                       # label of the row button that opens a game's details
NO_DETAILS = ""                     # no button: an untracked matched game has no details page
TRACKED, SEARCH_ONLY = "tracked", "single search reading"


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


def fmt_day(value: datetime | date | None) -> str:
    """A data day as on the chart axis: 7 Nov 2026."""
    return UNAVAILABLE if value is None else f"{value.day} {value:%b %Y}"


def fmt_day_range(first: datetime | None, last: datetime | None) -> str:
    """Training days, both included: 5 Nov 2026 – 9 Nov 2026 (one day: just that day)."""
    if first is None or last is None:
        return UNAVAILABLE
    return fmt_day(first) if first.date() == last.date() else f"{fmt_day(first)} – {fmt_day(last)}"


def evaluation_day(end: datetime | None) -> date | None:
    """The evaluation day of a training run from its `trained_at` / `evaluated_at`, the end of that day
    (00:00 UTC of the next day)."""
    return None if end is None else (end - timedelta(days=1)).date()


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


def data_time_moved_at(previous_now: datetime | None, previous_moved_at: float | None, now: datetime | None,
                       wall: float) -> float:
    """Wall-clock instant (seconds, injected by the caller) at which the dashboard's data time last changed.

    The wall clock only drives the "no new data" badge, never the data shown."""
    if previous_moved_at is None or now != previous_now:
        return wall
    return previous_moved_at


def is_stale(now: datetime | None, moved_at: float, wall: float) -> bool:
    """No data at all, or a data time that has not moved for STALE_AFTER_S seconds of wall time."""
    return now is None or wall - moved_at >= config.STALE_AFTER_S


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


def filter_rows(rows: list, genre: str | None = None, low: int = 0, high: int | None = None) -> list:
    """Rows (TrendRow or OpportunityRow, anything with `players`; `genre` only when filtering by genre) of `genre`
    (None: every genre) whose current players lie in [low, high] (high None: no upper limit).
    A game without player data is kept only while the range is the whole range: an unknown count is not inside a
    narrowed range, and it is never treated as zero."""
    if high is not None and high < low:
        raise ValueError(f"empty players range {low}..{high}")
    whole = low <= 0 and high is None
    out = []
    for r in rows:
        if genre is not None and r.genre != genre:
            continue
        if not whole and (r.players is None or r.players < low or (high is not None and r.players > high)):
            continue
        out.append(r)
    return out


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
    """Table rows with raw values (missing stays None); the app formats and labels the columns."""
    out = []
    for r in rows:
        row = {"game": r.name, "players": r.players}
        if platform == "roblox":
            row |= {"trend score": r.trend_score, "genre": r.genre}
        row |= {"growth 1h": r.growth_1h, "growth 3h": r.growth_3h, "growth 24h": r.growth_24h,
                "projection +3h": r.projection_3h, "details": OPEN}
        out.append(row)
    return out


@dataclass(frozen=True)
class TrendSummary:
    games: int                          # games in the platform's ranking window that pass the filters
    known_players: int                  # total of their known player counts (missing not counted as zero)
    without_players: int
    top_trend: TrendRow | None          # highest trend score (Roblox)
    top_growth: TrendRow | None         # highest growth 1h


def trend_summary(rows: list[TrendRow]) -> TrendSummary:
    """Headline numbers over the current games shown, after the filters and before the top N."""
    known = [r.players for r in rows if r.players is not None]
    scored = [r for r in rows if r.trend_score is not None]
    growing = [r for r in rows if r.growth_1h is not None]
    return TrendSummary(games=len(rows), known_players=sum(known), without_players=len(rows) - len(known),
                        top_trend=max(scored, key=lambda r: (r.trend_score, -r.id)) if scored else None,
                        top_growth=max(growing, key=lambda r: (r.growth_1h, -r.id)) if growing else None)


def trend_tiles(summary: TrendSummary, platform: str, window_min: int) -> list[dict]:
    """Headline tiles of Trending now for the animated tiles (live.live_tiles): raw values, missing stays None."""
    tiles = [{"id": "games", "label": "Games shown", "value": summary.games, "format": "int",
              "help": f"Games observed in the last {window_min} min of the platform's data time that pass the "
                      "filters."},
             {"id": "players", "label": "Players right now (known)", "value": summary.known_players,
              "format": "int", "help": f"{summary.without_players} games without player data are not counted."}]
    if platform == "roblox":
        top = summary.top_trend
        tiles.append({"id": "top_trend", "label": "Top trend score", "text": top.name if top else None,
                      "value": top.trend_score if top else None, "format": "float2",
                      "open": str(top.id) if top else None,
                      "help": "Trend score above 1: more players than the expected-players model predicts."})
    top = summary.top_growth
    tiles.append({"id": "top_growth", "label": "Fastest growth 1h", "text": top.name if top else None,
                  "value": top.growth_1h if top else None, "format": "pct", "open": str(top.id) if top else None,
                  "help": "The game whose players grew most in the last hour."})
    return tiles


def live_rows(rows: list[TrendRow], platform: str) -> list[dict]:
    """trend_table rows with the game id as the stable row key `_id` of the animated table."""
    return [{"_id": str(r.id), **t} for r, t in zip(rows, trend_table(rows, platform))]


# ---------------------------------------------------------------- game details

def projection_point(latest: dict | None) -> tuple[datetime, float] | None:
    """(ts + 3 h, projection_3h) of the latest 5-minute document; None without a projection."""
    if not latest or latest.get("projection_3h") is None:
        return None
    return latest["ts"] + PROJECTION_HORIZON, latest["projection_3h"]


@dataclass(frozen=True)
class UpdateMarker:
    ts: datetime                # the point where the new `updated` was first seen
    players: int | None         # players at that point: the marker sits on the line (None: no place on it)
    updated: datetime           # the game's own update time, for the tooltip


def update_markers(points: list[HistoryPoint]) -> list[UpdateMarker]:
    """Points whose `updated` differs from the previous known `updated` (points without it skipped)."""
    out, previous = [], None
    for p in points:
        if p.updated is None:
            continue
        if previous is not None and p.updated != previous:
            out.append(UpdateMarker(p.ts, p.players, p.updated))
        previous = p.updated
    return out


def fmt_update(updated: datetime) -> str:
    return f"Game updated {fmt_day(updated)} {updated:%H:%M} UTC"


def history_range(data_now: datetime, length: timedelta) -> tuple[datetime, datetime]:
    """[start, end) of the player chart: `length` back from the platform's data time, its latest bucket included."""
    return data_now - length, data_now + timedelta(seconds=1)


def last_with_players(points: list[HistoryPoint]) -> HistoryPoint | None:
    return next((p for p in reversed(points) if p.players is not None), None)


def chart_rows(points: list[HistoryPoint], projection: tuple[datetime, float] | None) -> list[dict]:
    """One table for the player chart: `players` per point (None leaves a gap) and `projection` only on the last
    point with players and at the projected time, so the dashed line joins exactly those two."""
    rows = [{"time": p.ts, "players": p.players, "projection": None} for p in points]
    last = last_with_players(points)
    if projection is None or last is None:
        return rows
    for r in rows:
        if r["time"] == last.ts:
            r["projection"] = last.players
    rows.append({"time": projection[0], "players": None, "projection": projection[1]})
    return rows


@dataclass(frozen=True)
class GameOption:
    platform: str
    id: int
    label: str


def game_options(games_by_platform: dict[str, dict[int, dict]]) -> list[GameOption]:
    """Every game of both platforms for the search box, by name (case-insensitive, surrounding spaces dropped), then
    platform and id; a game without a name is listed by its id."""
    out = []
    for platform, games in games_by_platform.items():
        for gid, g in games.items():
            name = (g.get("name") or "").strip() or f"{platform} {gid}"
            out.append(GameOption(platform, int(gid), f"{name} ({platform})"))
    return sorted(out, key=lambda o: (o.label.casefold(), o.platform, o.id))


def store_url(platform: str, game_id: int) -> str | None:
    """Public store page: Steam app pages are keyed by the app id; Roblox ids are universe ids, which have no
    stable public URL without the place id, so None."""
    return f"https://store.steampowered.com/app/{int(game_id)}" if platform == "steam" else None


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
    """Raw values (missing stays None); an untracked game is marked as a single search reading."""
    out = []
    for r in rows:
        out.append({"game": r.name, "source": [TRACKED if r.tracked else SEARCH_ONLY], "players": r.players,
                    "growth 3h": r.growth_3h if r.tracked else None,
                    "created": fmt_date(r.created) if r.created else None, "confidence": r.confidence,
                    "metrics at": fmt_ts(r.metrics_ts) if r.tracked
                    else f"single search reading at {fmt_ts(r.matched_at)}",
                    "details": OPEN if r.tracked else NO_DETAILS})
    return out


@dataclass(frozen=True)
class Saturation:
    matched: int            # distinct matched Roblox games
    known_players: int      # total of the known latest player counts
    without_players: int    # matched games without player data (not counted as zero)
    untracked: int          # matched games known only from the search result

    @property
    def tracked(self) -> int:
        """Matched games that are tracked: with metrics and a details page."""
        return self.matched - self.untracked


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
    """Raw values (missing stays None)."""
    return [{"game": r.name, "released": fmt_date(r.released), "players": r.players,
             "growth 1h": r.growth_1h, "growth 3h": r.growth_3h, "growth 24h": r.growth_24h,
             "matched games": r.saturation.matched, "tracked match": "yes" if r.saturation.tracked else "no",
             "their players (known)": r.saturation.known_players, "details": OPEN} for r in rows]


@dataclass(frozen=True)
class OpportunitySummary:
    candidates: int
    with_matches: int
    without_matches: int


def opportunity_summary(rows: list[OpportunityRow]) -> OpportunitySummary:
    matched = sum(r.saturation.matched > 0 for r in rows)
    return OpportunitySummary(len(rows), matched, len(rows) - matched)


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
    train_from: datetime | None = None
    train_to: datetime | None = None
    mae: float | None = None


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
                             doc.get("r2"), doc.get("rmse"), doc.get("n_eval"),
                             doc.get("train_from"), doc.get("train_to"), doc.get("mae")))
    return rows


@dataclass(frozen=True)
class HealthRow:
    platform: str
    source: str
    evaluated_at: datetime
    scores: dict[str, float]        # the mae_* / rmse_* / r2_* fields present in the document
    n: int | None
    in_use: bool                    # evaluation of the projection model that speed scores with

    def score(self, metric: str, predictor: str) -> float | None:
        return self.scores.get(f"{metric}_{predictor}")


SCORE_METRICS = ("mae", "rmse", "r2")
BASELINE = "baseline (reference)"
PREDICTOR_LABELS = {"model": "model", "now": "same as now", "yesterday": "same time yesterday"}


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
    names = {f"{m}_{k}" for m in SCORE_METRICS for k in PREDICTOR_LABELS}
    rows = [HealthRow(p, s, d["evaluated_at"], {k: v for k, v in d.items() if k in names and v is not None},
                      d.get("n"), (p, s, d["evaluated_at"]) in in_use) for (p, s), d in latest.items()]
    return sorted(rows, key=lambda r: (r.platform, r.source != "retrain", r.source))


def model_table(rows: list[ModelRow], health: list[HealthRow] | None = None) -> list[dict]:
    """Per model in use: its source, its training days and evaluation day (data days, not ages: the bootstrap
    model is trained on the whole archive, which a replay passes again), its evaluation as text.
    expected_players: R², RMSE, MAE and n eval from model_coeffs. projection_3h: those of its own evaluation in
    model_health (the health row in use); unavailable without one."""
    in_use = {r.platform: r for r in health or [] if r.in_use}
    out = []
    for r in rows:
        if r.model == PROJECTION_3H:
            h = in_use.get(r.platform)
            r2, rmse, mae, n = ((fmt_float(h.score("r2", "model"), 3), fmt_float(h.score("rmse", "model"), 1),
                                 fmt_float(h.score("mae", "model"), 1), fmt_int(h.n)) if h else (UNAVAILABLE,) * 4)
        else:
            r2, rmse, mae, n = fmt_float(r.r2, 3), fmt_float(r.rmse, 1), fmt_float(r.mae, 1), fmt_int(r.n_eval)
        out.append({"model": r.model, "platform": r.platform, "in use": r.source or r.status,
                    "trained on": fmt_day_range(r.train_from, r.train_to),
                    "evaluated on": fmt_day(evaluation_day(r.trained_at)),
                    "r2": r2, "rmse (players)": rmse, "mae (players)": mae, "n eval": n})
    return out


def health_table(rows: list[HealthRow]) -> list[dict]:
    """One row per evaluation and predictor (the model and its two baselines, scored on the same targets):
    raw MAE, RMSE and R² (missing stays None); the evaluation day as a data day. "in use" is said of the model row only:
    the baselines are references, never used for scoring."""
    return [{"platform": r.platform, "source": r.source,
             "in use": BASELINE if k != "model" else "yes" if r.in_use else "no",
             "evaluated on": fmt_day(evaluation_day(r.evaluated_at)),
             "predictor": label, "MAE": r.score("mae", k), "RMSE": r.score("rmse", k), "R2": r.score("r2", k),
             "n": r.n} for r in rows for k, label in PREDICTOR_LABELS.items()]
