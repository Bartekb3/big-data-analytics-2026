"""Settings and constants of the dashboard. Design: architecture/dashboard/README.md."""

import os
from dataclasses import dataclass
from datetime import timedelta

DATABASE = "gametrend"
# "Trending now": a game counts when its latest document with players was observed at most this long before
# the data time of its platform: room for a few polling cycles and a short gap
TRENDING_WINDOW = timedelta(minutes=20)
TOP_N = 50
# Steps of the "current players" range slider in Trending now; None as the upper end means no upper limit
PLAYER_STEPS = (0, 10, 50, 100, 500, 1_000, 5_000, 10_000, 50_000, 100_000, 500_000, 1_000_000, None)
STEAM_HORIZONS = ("growth_1h", "growth_3h", "growth_24h")
DEFAULT_STEAM_HORIZON = "growth_1h"
# Player chart ranges, ending at the data time of the game's platform
HISTORY_RANGES = {"24 h": timedelta(hours=24), "7 d": timedelta(days=7)}
DEFAULT_HISTORY_RANGE = "7 d"
# Live views rerun this often (wall clock, scheduling only). Short, so an accelerated replay (one 5-minute bucket
# every 10 s at 30x) shows each new bucket as it comes; one rerun of Trending reads MongoDB in about 0.1 s.
REFRESH_S = 5
# The header shows "no new data" when the data time has not moved for this long (wall clock, display only): far
# above the producers' request spacing (at most 15 s per source), so a quiet minute is not flagged
DEFAULT_MIN_PLAYERS = 1_000     # lower end of the players sliders at start (a value of PLAYER_STEPS)
STALE_AFTER_S = 300
# Display names of the platforms and their badge colors (st.badge color names, themed by .streamlit/config.toml)
PLATFORM_LABELS = {"roblox": "Roblox", "steam": "Steam"}
PLATFORM_BADGE = {"roblox": "blue", "steam": "violet"}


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
