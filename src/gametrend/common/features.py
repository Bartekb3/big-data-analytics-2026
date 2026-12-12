"""Model features and prediction, shared by speed (live scoring) and ml (training rows and evaluation).

Feature names and values: architecture/contracts/mongodb-collections.md#model-features; prediction, trend
score and projection: #metric-definitions. Design: architecture/common/README.md.

Plain functions on plain Python values, like metrics.py (timezone-aware UTC datetimes, `int | None`
counts; anything else raises ValueError). A feature dict holds every numeric feature and only the one-hot
features that are 1; a one-hot feature that is 0 is left out, it contributes 0 to the prediction either way.
"""

import math
from bisect import bisect_left
from dataclasses import dataclass
from datetime import datetime, timedelta

from .metrics import GROWTH_TOLERANCE, Observation, _check_count, _check_ts, _nearest, _player_index

EXPECTED_PLAYERS = "expected_players"
PROJECTION_3H = "projection_3h"
# (model, platform) pairs that exist; Steam has no expected-players model (no trend score)
MODEL_PAIRS = ((EXPECTED_PLAYERS, "roblox"), (PROJECTION_3H, "roblox"), (PROJECTION_3H, "steam"))

# Values fixed by the contract (Model features, Metric definitions)
TRAILING_WINDOW = timedelta(days=7)
MIN_TRAILING_HOURS = 24          # cold start: fewer hourly documents with players -> no trend score
NEUTRAL_LIKE_RATIO = 0.5         # like_ratio when the window has no usable votes
PROJECTION_HORIZON = timedelta(hours=3)
# hours before ts of the projection's reference levels: yesterday now (24 h) and yesterday at the target
# hour (24 h - 3 h); both must exist
REFERENCE_OFFSETS = (24, 21)
_HOUR = timedelta(hours=1)
_DAY = timedelta(days=1)


def _hour_onehot(prefix: str, ts: datetime) -> dict[str, float]:
    hour = _check_ts(ts).hour
    return {} if hour == 0 else {f"{prefix}_{hour}": 1.0}  # hour 0 is the reference level


def _hour_names(prefix: str) -> list[str]:
    return [f"{prefix}_{h}" for h in range(1, 24)]


def expected_players_names(genre_levels: list[str]) -> list[str]:
    """Feature names of the expected-players model, in the order of `preprocessing.features`."""
    return _hour_names("hour") + ["weekend"] + [f"genre_{g}" for g in genre_levels[1:]] + ["age_days",
                                                                                          "trailing_level",
                                                                                          "like_ratio"]


def is_weekend(ts: datetime) -> bool:
    """Saturday or Sunday of the UTC date of `ts`."""
    return _check_ts(ts).weekday() >= 5


def projection_names() -> list[str]:
    """Feature names of the +3 h projection model, in the order of `preprocessing.features`."""
    return ["level"] + [reference_name(k) for k in REFERENCE_OFFSETS] + _hour_names("target_hour")


def reference_name(hours: int) -> str:
    """Feature name of the reference level `hours` before ts: level_24h, level_21h."""
    return f"level_{hours}h"


@dataclass(frozen=True)
class HourlyPoint:
    """The fields of one game_metrics_hourly document the features read. Missing values are None."""

    hour_ts: datetime
    players: int | None = None
    up: int | None = None
    down: int | None = None

    def __post_init__(self):
        object.__setattr__(self, "hour_ts", _check_ts(self.hour_ts, "hour_ts"))
        for name in ("players", "up", "down"):
            _check_count(getattr(self, name), name)


@dataclass(frozen=True)
class Trailing:
    """Trailing values of one game before an hour: count of hourly documents with players, the mean of
    their log1p(players) (None when there are none) and the like ratio."""

    n_hours: int
    level: float | None
    like_ratio: float


def trailing_from_parts(n_hours: int, level_sum: float | None, up: int | None, down: int | None) -> Trailing:
    """`Trailing` from the raw parts of one window: the count of hourly documents with players, the sum of
    their log1p(players), and `up` / `down` of the latest document with `up + down > 0` (None when there is
    none). Used by `HourlyHistory.trailing` (ml) and on the parts of speed's MongoDB aggregation, so the
    division, the neutral like ratio and the cold-start count are computed in one place."""
    if isinstance(n_hours, bool) or not isinstance(n_hours, int) or n_hours < 0:
        raise ValueError(f"n_hours must be a nonnegative int, got {n_hours!r}")
    up, down = _check_count(up, "up"), _check_count(down, "down")
    level = None
    if n_hours > 0:
        if isinstance(level_sum, bool) or not isinstance(level_sum, (int, float)) or not math.isfinite(level_sum):
            raise ValueError(f"level_sum must be a finite number when n_hours > 0, got {level_sum!r}")
        level = level_sum / n_hours
    like = NEUTRAL_LIKE_RATIO
    if up is not None and down is not None and up + down > 0:
        like = up / (up + down)
    return Trailing(n_hours, level, like)


class HourlyHistory:
    """Hourly documents of one game, indexed by `hour_ts`."""

    def __init__(self, points):
        pts = sorted(points, key=lambda p: p.hour_ts)
        for p in pts:
            if not isinstance(p, HourlyPoint):
                raise ValueError(f"expected HourlyPoint, got {p!r}")
        for a, b in zip(pts, pts[1:]):
            if a.hour_ts == b.hour_ts:
                raise ValueError(f"two hourly documents for {a.hour_ts}")
        self._times = [p.hour_ts for p in pts]
        self._points = pts

    @property
    def points(self) -> list[HourlyPoint]:
        """The documents in time order."""
        return list(self._points)

    def at(self, hour: datetime) -> HourlyPoint | None:
        hour = _check_ts(hour, "hour")
        i = bisect_left(self._times, hour)
        return self._points[i] if i < len(self._times) and self._times[i] == hour else None

    def trailing(self, ts: datetime) -> Trailing:
        """Values over the documents with `hour_ts` in `[hour(ts) - 7 d, hour(ts))`."""
        end = _check_ts(ts).replace(minute=0, second=0, microsecond=0)
        lo, hi = bisect_left(self._times, end - TRAILING_WINDOW), bisect_left(self._times, end)
        window = self._points[lo:hi]
        levels = [math.log1p(p.players) for p in window if p.players is not None]
        up = down = None
        for p in reversed(window):  # latest first
            if p.up is not None and p.down is not None and p.up + p.down > 0:
                up, down = p.up, p.down
                break
        return trailing_from_parts(len(levels), sum(levels) if levels else None, up, down)


def expected_players_features(ts: datetime, created: datetime | None, genre_l1: str | None,
                              genre_levels: list[str], trailing: Trailing) -> dict[str, float] | None:
    """Features of the expected-players model at `ts`; None when the trend score is absent by the
    contract (no `created`, or fewer than 24 hourly documents with players in the trailing window)."""
    ts = _check_ts(ts)
    if created is None or trailing.n_hours < MIN_TRAILING_HOURS:
        return None
    created = _check_ts(created, "created")
    features = _hour_onehot("hour", ts)
    if is_weekend(ts):
        features["weekend"] = 1.0  # weekdays are the reference level
    if genre_l1 is not None and genre_l1 in genre_levels[1:]:
        features[f"genre_{genre_l1}"] = 1.0
    features["age_days"] = (ts - created) / _DAY
    features["trailing_level"] = trailing.level
    features["like_ratio"] = trailing.like_ratio
    return features


def projection_features(ts: datetime, players: int | None, refs: dict[int, int | None]) -> dict[str, float] | None:
    """Features of the +3 h projection at `ts`. `refs`: players of the reference point k hours before `ts`
    (k in REFERENCE_OFFSETS; None or missing when it does not exist). None when the projection is absent by
    the contract (no `players`, or a missing or zero reference: like a growth reference, a zero is not
    used, since a false zero of the API would blow the prediction up)."""
    ts = _check_ts(ts)
    players = _check_count(players, "players")
    if players is None:
        return None
    features = {"level": math.log1p(players)}
    for k in REFERENCE_OFFSETS:
        ref = _check_count(refs.get(k), f"refs[{k}]")
        if ref is None or ref == 0:
            return None
        features[reference_name(k)] = math.log1p(ref)
    features.update(_hour_onehot("target_hour", ts + PROJECTION_HORIZON))
    return features


def hourly_refs(history: HourlyHistory, hour_ts: datetime) -> dict[int, int | None]:
    """Training: the references are the hourly documents of exactly `hour_ts - k h`."""
    out = {}
    for k in REFERENCE_OFFSETS:
        p = history.at(hour_ts - k * _HOUR)
        out[k] = None if p is None else p.players
    return out


class ObservationRefs:
    """5-minute references: the observation with players nearest to `ts - k h`, at most 15 minutes away
    (the growth reference rule; a tie goes to the earlier one)."""

    def __init__(self, observations):
        self._index = _player_index(observations)

    def refs(self, ts: datetime) -> dict[int, int | None]:
        ts = _check_ts(ts)
        out = {}
        for k in REFERENCE_OFFSETS:
            obs: Observation | None = _nearest(self._index, ts - k * _HOUR, GROWTH_TOLERANCE)
            out[k] = None if obs is None else obs.players
        return out


class InvalidModel(ValueError):
    """A `model_coeffs` document that does not fit the features computed here."""


def _is_number(v) -> bool:
    return not isinstance(v, bool) and isinstance(v, (int, float)) and math.isfinite(v)


def _str_list(value, name: str) -> list[str]:
    if not isinstance(value, list) or not all(isinstance(x, str) for x in value):
        raise InvalidModel(f"{name} must be a list of strings, got {value!r}")
    if len(set(value)) != len(value):
        raise InvalidModel(f"{name} has duplicates")
    return value


def check_model(doc: dict) -> None:
    """Raise InvalidModel unless the `model_coeffs` document fits these feature functions: a known
    (model, platform); the keys of `coeffs` are exactly `preprocessing.features` plus `intercept`, all finite
    numbers; `preprocessing.features` lies within the names computed here (for `expected_players`, with its
    `preprocessing.genre_levels`). ml calls it before writing a model, speed after reading one."""
    model, platform = doc.get("model"), doc.get("platform")
    if (model, platform) not in MODEL_PAIRS:
        raise InvalidModel(f"unknown model/platform {model!r}/{platform!r}")
    coeffs, pre = doc.get("coeffs"), doc.get("preprocessing")
    if not isinstance(coeffs, dict) or not isinstance(pre, dict):
        raise InvalidModel("coeffs and preprocessing must be objects")
    features = _str_list(pre.get("features"), "preprocessing.features")
    if set(coeffs) != set(features) | {"intercept"} or "intercept" in features:
        missing = sorted((set(features) | {"intercept"}) - set(coeffs))
        extra = sorted(set(coeffs) - set(features) - {"intercept"})
        raise InvalidModel(f"coeffs keys differ from preprocessing.features + intercept: "
                           f"missing {missing}, extra {extra}")
    bad = sorted(k for k, v in coeffs.items() if not _is_number(v))
    if bad:
        raise InvalidModel(f"coefficients that are not finite numbers: {bad}")
    if model == EXPECTED_PLAYERS:
        known = expected_players_names(_str_list(pre.get("genre_levels"), "preprocessing.genre_levels"))
    else:
        known = projection_names()
    unknown = sorted(set(features) - set(known))
    if unknown:
        raise InvalidModel(f"features not computed for {model}: {unknown}")


def predict(coeffs: dict[str, float], features: dict[str, float]) -> float:
    """`intercept + sum(coeffs[f] * x[f])` over the features; a feature without a coefficient contributes 0."""
    total = coeffs["intercept"]
    for name, value in features.items():
        total += coeffs.get(name, 0.0) * value
    return total


def to_players(prediction: float) -> float:
    """A prediction on the log1p scale -> players, never negative (the projection formula)."""
    return max(0.0, math.expm1(prediction))


def trend_score(players: int, prediction: float) -> float:
    """`players / max(1, exp(prediction) - 1)` with the expected-players prediction."""
    return _check_count(players, "players") / max(1.0, math.expm1(prediction))


def projection(prediction: float) -> float:
    """`max(0, exp(prediction) - 1)` with the +3 h projection prediction."""
    return to_players(prediction)
