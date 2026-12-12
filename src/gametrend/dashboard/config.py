"""Settings and constants of the dashboard. Design: architecture/dashboard/README.md."""

import os
from dataclasses import dataclass
from datetime import timedelta

DATABASE = "gametrend"
# "Trending now": a game counts when its latest document with players was observed at most this long before
# the data time of its platform: room for a few polling cycles and a short gap
TRENDING_WINDOW = timedelta(minutes=20)
TOP_N = 50
STEAM_HORIZONS = ("growth_1h", "growth_3h", "growth_24h")
DEFAULT_STEAM_HORIZON = "growth_1h"
# Player chart ranges, ending at the data time of the game's platform
HISTORY_RANGES = {"24 h": timedelta(hours=24), "7 d": timedelta(days=7)}
DEFAULT_HISTORY_RANGE = "24 h"
# Live views rerun this often (wall clock, scheduling only)
REFRESH_S = 60


@dataclass(frozen=True)
class Settings:
    mongo_uri: str
    database: str = DATABASE


def settings_from_env(env=None) -> Settings:
    """MONGO_URI (required)."""
    env = os.environ if env is None else env
    mongo_uri = env.get("MONGO_URI", "")
    if not mongo_uri:
        raise ValueError("environment variable MONGO_URI is not set")
    return Settings(mongo_uri=mongo_uri)
