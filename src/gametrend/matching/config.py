"""Settings and constants of clone matching. Design: architecture/matching/README.md."""

import os
from dataclasses import dataclass
from datetime import timedelta

DATABASE = "gametrend"
# Minimum confidence of a stored pair. PROVISIONAL until the labelled sample is evaluated; then change it
# here and in architecture/matching/README.md (not only in .env).
DEFAULT_THRESHOLD = 0.8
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
DEFAULT_EXPORT_DIR = "export/matching"


@dataclass(frozen=True)
class Settings:
    mongo_uri: str
    api_url: str = DEFAULT_API_URL
    threshold: float = DEFAULT_THRESHOLD
    database: str = DATABASE

    def __post_init__(self):
        if not 0.0 <= self.threshold <= 1.0:
            raise ValueError(f"threshold must be within 0..1, got {self.threshold}")

    @property
    def search_url(self) -> str:
        return self.api_url.rstrip("/") + SEARCH_PATH


def settings_from_env(env=None, api_url: str | None = None, threshold: float | None = None) -> Settings:
    """MONGO_URI (required), MATCHING_API_URL, MATCHING_THRESHOLD; command-line values win."""
    env = os.environ if env is None else env
    mongo_uri = env.get("MONGO_URI")
    if not mongo_uri:
        raise ValueError("environment variable MONGO_URI is not set")
    if threshold is None:
        raw = env.get("MATCHING_THRESHOLD")
        threshold = float(raw) if raw else DEFAULT_THRESHOLD
    return Settings(mongo_uri=mongo_uri, api_url=api_url or env.get("MATCHING_API_URL") or DEFAULT_API_URL,
                    threshold=threshold)
