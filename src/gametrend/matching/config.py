"""Settings and constants of clone matching. Design: architecture/matching/README.md."""

import os
from dataclasses import dataclass
from datetime import timedelta

DATABASE = "gametrend"
# Minimum confidence of a stored pair, per group: tracked hits (title + description + date rule) and
# untracked hits (title only). Lowered from 0.5 / 0.9 (the labelled sample, docs/M3/matching/sample.csv) to show
# more possible counterparts; change them here and in architecture/matching/README.md, not only in .env.
DEFAULT_THRESHOLD_TRACKED = 0.3
DEFAULT_THRESHOLD_UNTRACKED = 0.6
# Steam clone candidates: released at most this long before data time (same rule as the tracked set,
# architecture/batch/README.md#tracked-set-rules)
CANDIDATE_MAX_AGE = timedelta(days=90)
# Mock API by default (development runs on the mock); https://apis.roblox.com for the real API
DEFAULT_API_URL = "http://127.0.0.1:8080"
SEARCH_PATH = "/search-api/omni-search"
HTTP_TIMEOUT_S = 10
# Pause between two search requests (wall clock, scheduling only): the real API is rate-limited
SEARCH_PACE_S = 1.0
USER_AGENT = "gametrend-matching/0.1"

# Labelling sample: confidence bins (lower edges; the last bin includes 1.0), pairs drawn per bin and
# group (tracked / untracked), pairs drawn below the first edge per group, fixed seed
BIN_EDGES = (0.5, 0.6, 0.7, 0.8, 0.9)
SAMPLE_PER_BIN = 10
SAMPLE_BELOW = 5
SAMPLE_SEED = 42
# thresholds the evaluate command reports recall (the main metric) and precision for
EVAL_THRESHOLDS = (0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9)
DEFAULT_EXPORT_DIR = "export/matching"


@dataclass(frozen=True)
class Thresholds:
    tracked: float = DEFAULT_THRESHOLD_TRACKED
    untracked: float = DEFAULT_THRESHOLD_UNTRACKED

    def __post_init__(self):
        for name, value in (("tracked", self.tracked), ("untracked", self.untracked)):
            if not 0.0 <= value <= 1.0:
                raise ValueError(f"{name} threshold must be within 0..1, got {value}")

    def of(self, tracked: bool) -> float:
        return self.tracked if tracked else self.untracked


@dataclass(frozen=True)
class Settings:
    mongo_uri: str
    api_url: str = DEFAULT_API_URL
    thresholds: Thresholds = Thresholds()
    database: str = DATABASE

    @property
    def search_url(self) -> str:
        return self.api_url.rstrip("/") + SEARCH_PATH


def _threshold(value: float | None, env, name: str, default: float) -> float:
    if value is not None:
        return value
    raw = env.get(name)
    return float(raw) if raw else default


def settings_from_env(env=None, api_url: str | None = None, threshold_tracked: float | None = None,
                      threshold_untracked: float | None = None, require_mongo: bool = True) -> Settings:
    """MONGO_URI (required unless `require_mongo` is False), MATCHING_API_URL, MATCHING_THRESHOLD_TRACKED,
    MATCHING_THRESHOLD_UNTRACKED; command-line values win."""
    env = os.environ if env is None else env
    mongo_uri = env.get("MONGO_URI", "")
    if not mongo_uri and require_mongo:
        raise ValueError("environment variable MONGO_URI is not set")
    thresholds = Thresholds(
        tracked=_threshold(threshold_tracked, env, "MATCHING_THRESHOLD_TRACKED", DEFAULT_THRESHOLD_TRACKED),
        untracked=_threshold(threshold_untracked, env, "MATCHING_THRESHOLD_UNTRACKED", DEFAULT_THRESHOLD_UNTRACKED))
    return Settings(mongo_uri=mongo_uri, api_url=api_url or env.get("MATCHING_API_URL") or DEFAULT_API_URL,
                    thresholds=thresholds)
