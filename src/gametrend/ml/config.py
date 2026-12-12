"""Settings of the archive dataset builder (build_dataset.py) and of the training runs (training.py,
bootstrap.py, retrain.py); both are described in architecture/ml/README.md."""

from datetime import date

# --- training runs ---

# A UTC day is complete for a platform when at least this many of its hours have an hourly row of that
# platform. Bootstrap: an incomplete training or evaluation day is an error. Retraining: an incomplete
# evaluation day means no training this cycle; incomplete training days are left out of the window.
MIN_HOURS_PER_DAY = 20
# Training window of one run: at most this many complete days before the evaluation day E, at least the
# minimum (with E: at least 3 complete days)
MAX_TRAIN_DAYS = 6
MIN_TRAIN_DAYS = 2
# A model and platform with fewer training rows gets no document in that run
MIN_TRAIN_ROWS = 500

# Bootstrap run: fixed days (5 Nov is partial), output committed to the repository
BOOTSTRAP_TRAIN_DAYS = (date(2026, 11, 6), date(2026, 11, 7), date(2026, 11, 8), date(2026, 11, 9))
BOOTSTRAP_EVAL_DAY = date(2026, 11, 10)
BOOTSTRAP_FILE = "infra/models/bootstrap.json"

# --- archive dataset builder ---

# Hours aggregated per window (plus one hour before it for the new_visits predecessor). Bounds memory:
# only the events of one window are held at a time. The result does not depend on it.
DEFAULT_WINDOW_HOURS = 6

DEFAULT_RAW_DIR = "gametrend-data/raw"
DEFAULT_OUT_DIR = "gametrend-data/derived"

# Collector feeds that carry hourly or metadata fields; the other feeds (sorts, charts, search) are not read
FEEDS = ("roblox_games", "roblox_votes", "steam_players", "steam_appdetails")

HOURLY_FILE = "hourly.parquet"
BUCKETS_FILE = "buckets_5m.parquet"
GAMES_FILE = "games.parquet"
MANIFEST_FILE = "manifest.json"
