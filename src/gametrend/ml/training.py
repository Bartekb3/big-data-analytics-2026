"""One training run: days, input ranges, training rows, fit, evaluation, model documents. Pure logic.

Design: architecture/ml/README.md#training-runs. Features and prediction come from gametrend.common.features
(the code speed scores with); documents: architecture/contracts/mongodb-collections.md#model_coeffs and
#model_health. No Spark, MongoDB or files here: the fit is injected (`fit(X, y) -> (coefficients,
intercept)`, Spark MLlib in spark_fit.py), the data comes from sources.py. Both runs (bootstrap, retraining)
call `train_run` with the same kind of input, so for the same data and E they give the same documents.
"""

import math
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from typing import Callable

from ..common.features import (EXPECTED_PLAYERS, MIN_TRAILING_HOURS, MODEL_PAIRS, PROJECTION_3H,
                               PROJECTION_HORIZON, REFERENCE_OFFSETS, TRAILING_WINDOW, HourlyHistory, HourlyPoint, ObservationRefs,
                               expected_players_features, expected_players_names, hourly_refs, predict,
                               projection, projection_features, projection_names, to_players)
from ..common.metrics import BUCKET, GROWTH_TOLERANCE, Observation, _check_ts
from . import config

HOUR = timedelta(hours=1)
DAY = timedelta(days=1)
PLATFORMS = ("roblox", "steam")
PAIRS = MODEL_PAIRS  # (model, platform) pairs of one run
YESTERDAY = timedelta(hours=24)
REFERENCE_SPAN = max(REFERENCE_OFFSETS) * HOUR  # oldest projection reference before ts

Fit = Callable[[list[list[float]], list[float]], tuple[list[float], float]]


# --- days and ranges -------------------------------------------------------------------------------------

def day_start(d: date) -> datetime:
    return datetime.combine(d, time(0), tzinfo=timezone.utc)


def day_end(d: date) -> datetime:
    """End of day `d` (00:00 UTC of the next day): `trained_at` / `evaluated_at` of a run with E = d."""
    return day_start(d) + DAY


def hours_by_platform(hourly) -> dict[str, set[datetime]]:
    """Hours that have at least one hourly row, per platform."""
    out: dict[str, set[datetime]] = defaultdict(set)
    for row in hourly:
        out[row["platform"]].add(row["hour_ts"])
    return out


def complete_days(hours: set[datetime], min_hours: int = config.MIN_HOURS_PER_DAY) -> set[date]:
    """UTC days with at least `min_hours` hours in `hours` (the hours of one platform)."""
    count: dict[date, int] = defaultdict(int)
    for h in hours:
        count[_check_ts(h).date()] += 1
    return {d for d, n in count.items() if n >= min_hours}


def missing_hours(hours: set[datetime], start: datetime, span: timedelta) -> list[datetime]:
    """Hours of `[start, start + span)` not in `hours`."""
    out, h = [], start
    while h < start + span:
        if h not in hours:
            out.append(h)
        h += HOUR
    return out


def evaluation_day(available_end: datetime) -> date:
    """The latest day E whose end + 3 h is covered by the closed hours ending at `available_end`: the
    projection targets of the last hours of E lie in the first 3 hours of the next day."""
    return (_check_ts(available_end) - PROJECTION_HORIZON).date() - DAY


def retrain_days(e: date, complete: set[date], max_days: int = config.MAX_TRAIN_DAYS,
                 min_days: int = config.MIN_TRAIN_DAYS) -> list[date] | None:
    """Complete days among the `max_days` days before E, ascending; None when fewer than `min_days`."""
    days = [e - k * DAY for k in range(max_days, 0, -1) if e - k * DAY in complete]
    return days if len(days) >= min_days else None


@dataclass(frozen=True)
class Ranges:
    """What one run reads: hourly rows with `hour_ts` and 5-minute buckets with `ts` in [from, to)."""

    hourly_from: datetime
    hourly_to: datetime
    buckets_from: datetime
    buckets_to: datetime


def read_ranges(train_from: date, e: date) -> Ranges:
    """Hourly: the trailing window (7 d) and the projection references (24 h) of the first training hour
    up to the projection targets of the last hour of E. Buckets (projection evaluation on E): the oldest
    reference (ts - 24 h, 15 min tolerance on `observed_at`, which lies up to 5 min after a bucket's `ts`;
    it also covers the "same time yesterday" baseline at ts + 3 h - 24 h) up to the targets."""
    end = day_end(e) + PROJECTION_HORIZON
    return Ranges(hourly_from=day_start(train_from) - max(TRAILING_WINDOW, REFERENCE_SPAN), hourly_to=end,
                  buckets_from=day_start(e) - REFERENCE_SPAN - GROWTH_TOLERANCE - BUCKET,
                  buckets_to=end + GROWTH_TOLERANCE)


# --- input -----------------------------------------------------------------------------------------------

@dataclass
class TrainingData:
    """Input of one run, plain values, absent = None or missing key.

    hourly: rows {platform, id, hour_ts, players, up, down}; buckets: rows {platform, id, ts, observed_at,
    players}; games: (platform, id) -> {genre_l1, created}."""

    hourly: list[dict]
    buckets: list[dict]
    games: dict[tuple[str, int], dict]


def histories(hourly, platform: str) -> dict[int, HourlyHistory]:
    points: dict[int, list[HourlyPoint]] = defaultdict(list)
    for row in hourly:
        if row["platform"] == platform:
            points[row["id"]].append(HourlyPoint(row["hour_ts"], row.get("players"), row.get("up"), row.get("down")))
    return {gid: HourlyHistory(pts) for gid, pts in sorted(points.items())}


# --- rows ------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class Row:
    """One training or evaluation row: features, target on the log1p scale, target in players."""

    gid: int
    ts: datetime
    features: dict[str, float]
    label: float
    players: int


def _expected_candidates(hists: dict[int, HourlyHistory], games: dict, days: set[date]):
    """(gid, point, genre_l1, created, trailing) of the rows that pass the trend-score absence rules."""
    for gid, hist in hists.items():
        info = games.get(("roblox", gid), {})
        created = info.get("created")
        if created is None:
            continue
        for p in hist.points:
            if p.players is None or p.hour_ts.date() not in days:
                continue
            tr = hist.trailing(p.hour_ts)
            if tr.n_hours < MIN_TRAILING_HOURS:
                continue
            yield gid, p, info.get("genre_l1"), created, tr


def genre_levels(hists: dict[int, HourlyHistory], games: dict, train_days: set[date]) -> list[str]:
    """The `genre_l1` values of the training rows after every filter, sorted (first = reference), so no
    genre gives an all-zero column."""
    return sorted({genre for _, _, genre, _, _ in _expected_candidates(hists, games, train_days) if genre is not None})


def expected_rows(hists: dict[int, HourlyHistory], games: dict, days: set[date], levels: list[str]) -> list[Row]:
    rows = []
    for gid, p, genre, created, tr in _expected_candidates(hists, games, days):
        f = expected_players_features(p.hour_ts, created, genre, levels, tr)
        rows.append(Row(gid, p.hour_ts, f, math.log1p(p.players), p.players))
    return rows


def projection_rows(hists: dict[int, HourlyHistory], days: set[date]) -> list[Row]:
    """Hourly rows with the target hour document (players) and both reference hour documents (players)."""
    rows = []
    for gid, hist in hists.items():
        for p in hist.points:
            if p.players is None or p.hour_ts.date() not in days:
                continue
            target = hist.at(p.hour_ts + PROJECTION_HORIZON)
            if target is None or target.players is None:
                continue
            f = projection_features(p.hour_ts, p.players, hourly_refs(hist, p.hour_ts))
            if f is not None:
                rows.append(Row(gid, p.hour_ts, f, math.log1p(target.players), target.players))
    return rows


# --- fit -------------------------------------------------------------------------------------------------

class Skipped(Exception):
    """A model and platform get no document in this run (too few rows, a degenerate or failed fit)."""


class FitFailed(Exception):
    """Raised by a fit for a numerical failure of the data (e.g. a singular matrix). Any other exception
    of the fit (Spark or Py4J down, interrupted) is not a property of the data and propagates."""


def vectorize(rows: list[Row], names: list[str]) -> tuple[list[list[float]], list[float]]:
    """Dense vectors in the order of `names` (absent one-hot = 0)."""
    known = set(names)
    X = []
    for r in rows:
        unknown = set(r.features) - known
        if unknown:
            raise ValueError(f"features without a column: {sorted(unknown)}")
        X.append([float(r.features.get(n, 0.0)) for n in names])
    return X, [r.label for r in rows]


def constant_columns(X: list[list[float]], names: list[str]) -> list[str]:
    """Columns with one value in every row: collinear with the intercept, the normal equations are singular."""
    if not X:
        return []
    first = X[0]
    varying = [False] * len(names)
    for x in X:
        for i, v in enumerate(x):
            if v != first[i]:
                varying[i] = True
    return [n for n, v in zip(names, varying) if not v]


def fit_coeffs(rows: list[Row], names: list[str], fit: Fit, min_rows: int) -> dict[str, float]:
    """`coeffs` of `model_coeffs`; raises Skipped when no usable model comes out."""
    if len(rows) < min_rows:
        raise Skipped(f"{len(rows)} training rows, minimum {min_rows}")
    X, y = vectorize(rows, names)
    constant = constant_columns(X, names)
    if constant:
        raise Skipped(f"constant feature column(s) {', '.join(constant)}: singular fit")
    try:
        coefs, intercept = fit(X, y)
    except FitFailed as exc:  # only numerical failures; infrastructure errors fail the run (batch step)
        raise Skipped(f"fit failed: {exc}") from exc
    coefs = [float(c) for c in coefs]
    if len(coefs) != len(names) or not all(math.isfinite(c) for c in coefs + [float(intercept)]):
        raise Skipped("fit returned a wrong number of or non-finite coefficients")
    return {**dict(zip(names, coefs)), "intercept": float(intercept)}


# --- evaluation ------------------------------------------------------------------------------------------

TRAILING_BASELINE = "trailing"   # field suffix of the expected_players baseline


def _log_scores(log_preds: list[float], rows: list[Row], suffix: str = "") -> dict:
    """`mae<suffix>` and `rmse<suffix>` in players (prediction converted with to_players), `r2<suffix>` on the
    log1p scale; no `r2<suffix>` when the targets do not vary. Rows non-empty."""
    n = len(rows)
    players = [to_players(p) for p in log_preds]
    out = {f"mae{suffix}": sum(abs(r.players - p) for r, p in zip(rows, players)) / n,
           f"rmse{suffix}": math.sqrt(sum((r.players - p) ** 2 for r, p in zip(rows, players)) / n)}
    mean = sum(r.label for r in rows) / n
    ss_tot = sum((r.label - mean) ** 2 for r in rows)
    if ss_tot > 0:
        out[f"r2{suffix}"] = 1 - sum((r.label - p) ** 2 for r, p in zip(rows, log_preds)) / ss_tot
    return out


def evaluate_expected(coeffs: dict[str, float], rows: list[Row]) -> dict:
    """The model (`mae`, `rmse`, `r2`) and the "trailing level" baseline (`mae_trailing`, `rmse_trailing`,
    `r2_trailing`: the game's trailing level as the prediction, i.e. as many players as over the last 7 days)
    on the same rows, plus `n_eval`. MAE and RMSE in players, R² on the log1p scale (the scale of the fit);
    {} without rows, no R² when the targets do not vary."""
    if not rows:
        return {}
    out = _log_scores([predict(coeffs, r.features) for r in rows], rows)
    out |= _log_scores([r.features["trailing_level"] for r in rows], rows, f"_{TRAILING_BASELINE}")
    return {**out, "n_eval": len(rows)}


PREDICTORS = ("model", "now", "yesterday")   # the projection and its two baselines, field suffixes


def prediction_scores(predictions: list[float], targets: list[float], suffix: str) -> dict:
    """`mae_<suffix>` and `rmse_<suffix>` in players, `r2_<suffix>` on the log1p scale (the scale of the fit, as
    for expected_players); no `r2_<suffix>` when the targets do not vary. Both lists non-empty, same length."""
    n = len(targets)
    out = {f"mae_{suffix}": sum(abs(p - t) for p, t in zip(predictions, targets)) / n,
           f"rmse_{suffix}": math.sqrt(sum((p - t) ** 2 for p, t in zip(predictions, targets)) / n)}
    logs = [math.log1p(t) for t in targets]
    mean = sum(logs) / n
    ss_tot = sum((y - mean) ** 2 for y in logs)
    if ss_tot > 0:
        ss_res = sum((math.log1p(p) - y) ** 2 for p, y in zip(predictions, logs))
        out[f"r2_{suffix}"] = 1 - ss_res / ss_tot
    return out


def evaluate_projection(coeffs: dict[str, float], buckets, platform: str, e: date) -> dict | None:
    """MAE and RMSE in players and R² on the log1p scale of the projection and of the two baselines on the
    5-minute buckets of E, with the feature function speed uses; all on exactly the same targets. Scored:
    buckets where the projection is defined and the target (`players` at ts + 3 h), "same as now" and "same
    time yesterday" (`players` at ts + 3 h - 24 h) exist. None when nothing is scored."""
    by_game: dict[int, list[dict]] = defaultdict(list)
    for b in buckets:
        if b["platform"] == platform:
            by_game[b["id"]].append(b)
    start, end = day_start(e), day_end(e)
    preds: dict[str, list[float]] = {k: [] for k in PREDICTORS}
    targets: list[float] = []
    for gid in sorted(by_game):
        rows = sorted(by_game[gid], key=lambda b: b["ts"])
        players_at = {b["ts"]: b.get("players") for b in rows}
        refs = ObservationRefs([Observation(b["observed_at"], b.get("players")) for b in rows])
        for b in rows:
            ts, players = b["ts"], b.get("players")
            if not start <= ts < end or players is None:
                continue
            target = players_at.get(ts + PROJECTION_HORIZON)
            yesterday = players_at.get(ts + PROJECTION_HORIZON - YESTERDAY)
            if target is None or yesterday is None:
                continue
            f = projection_features(ts, players, refs.refs(ts))
            if f is None:
                continue
            targets.append(target)
            preds["model"].append(projection(predict(coeffs, f)))
            preds["now"].append(players)
            preds["yesterday"].append(yesterday)
    if not targets:
        return None
    out: dict = {}
    for suffix in PREDICTORS:
        out |= prediction_scores(preds[suffix], targets, suffix)
    return {**out, "n": len(targets)}


# --- run -------------------------------------------------------------------------------------------------

@dataclass
class PairResult:
    """Documents of one model and platform; `health` only for the projection (None: nothing scored)."""

    model: str
    platform: str
    coeffs: dict
    health: dict | None = None


@dataclass
class RunResult:
    results: list[PairResult] = field(default_factory=list)
    skipped: list[tuple[str, str, str]] = field(default_factory=list)  # (model, platform, reason)


def coeffs_document(model: str, platform: str, source: str, e: date, train_days: list[date],
                    coeffs: dict, names: list[str], levels: list[str] | None, evaluation: dict) -> dict:
    preprocessing = {"features": list(names)}
    if levels is not None:
        preprocessing["genre_levels"] = list(levels)
    return {"model": model, "platform": platform, "source": source, "trained_at": day_end(e), "coeffs": coeffs,
            "preprocessing": preprocessing, "train_from": day_start(train_days[0]),
            "train_to": day_start(train_days[-1]), **evaluation}


def health_document(platform: str, source: str, e: date, evaluation: dict) -> dict:
    return {"platform": platform, "source": source, "evaluated_at": day_end(e), **evaluation}


def train_run(data: TrainingData, e: date, train_days: dict[str, list[date]], source: str, fit: Fit,
              pairs=PAIRS, min_rows: int = config.MIN_TRAIN_ROWS) -> RunResult:
    """Fit the `pairs` on their platform's training days, evaluate on E, build the documents.

    `train_days`: platform -> training days (ascending, all before E); a pair whose platform is missing is
    skipped. A pair that cannot be fitted is skipped with the reason, the others go on.
    """
    result = RunResult()
    hists_cache: dict[str, dict[int, HourlyHistory]] = {}
    for model, platform in pairs:
        days = train_days.get(platform)
        if not days:
            result.skipped.append((model, platform, "no training days"))
            continue
        if any(d >= e for d in days):
            raise ValueError(f"training days {days} must lie before the evaluation day {e}")
        if platform not in hists_cache:
            hists_cache[platform] = histories(data.hourly, platform)
        hists = hists_cache[platform]
        try:
            if model == EXPECTED_PLAYERS:
                levels = genre_levels(hists, data.games, set(days))
                names = expected_players_names(levels)
                coeffs = fit_coeffs(expected_rows(hists, data.games, set(days), levels), names, fit, min_rows)
                evaluation = evaluate_expected(coeffs, expected_rows(hists, data.games, {e}, levels))
                doc = coeffs_document(model, platform, source, e, days, coeffs, names, levels, evaluation)
                result.results.append(PairResult(model, platform, doc))
            elif model == PROJECTION_3H:
                names = projection_names()
                coeffs = fit_coeffs(projection_rows(hists, set(days)), names, fit, min_rows)
                doc = coeffs_document(model, platform, source, e, days, coeffs, names, None, {})
                health = evaluate_projection(coeffs, data.buckets, platform, e)
                result.results.append(PairResult(model, platform, doc,
                                                 None if health is None else health_document(platform, source, e, health)))
            else:
                raise ValueError(f"unknown model {model!r}")
        except Skipped as exc:
            result.skipped.append((model, platform, str(exc)))
    return result
