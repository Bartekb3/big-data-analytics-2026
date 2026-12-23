"""Read-only matching store over the archive dataset (gametrend-data/derived), for the labelling export
without MongoDB, ingestion or speed. Same interface as MatchStore minus the bv_matches write.

Files: written by gametrend.ml.build_dataset (games.parquet in the `games` field names, buckets_5m.parquet
with `observed_at`). Data time is the latest `observed_at` of the buckets, as MatchStore takes it from
game_metrics.
"""

from datetime import datetime
from pathlib import Path

from ..common.normalize import to_python

GAMES_FILE = "games.parquet"
BUCKETS_FILE = "buckets_5m.parquet"


def to_doc(row: dict, fields: tuple[str, ...]) -> dict:
    """A dataset row -> a `games`-like document; missing values (None, NaN, NaT) are left out."""
    doc = {}
    for f in fields:
        value = to_python(row.get(f))
        if value is not None:
            doc[f] = value
    return doc


class DatasetStore:
    def __init__(self, dataset_dir: Path):
        import pandas as pd

        self.dir = Path(dataset_dir)
        missing = [n for n in (GAMES_FILE, BUCKETS_FILE) if not (self.dir / n).exists()]
        if missing:
            raise FileNotFoundError(f"{', '.join(missing)} not in {self.dir}: run python -m gametrend.ml.build_dataset")
        self._games = pd.read_parquet(self.dir / GAMES_FILE)
        self._observed = pd.read_parquet(self.dir / BUCKETS_FILE, columns=["observed_at"])["observed_at"]

    def latest_observed(self) -> list[datetime | None]:
        if self._observed.empty:
            return []
        return [to_python(self._observed.max())]

    def _rows(self, platform: str):
        return self._games[self._games["platform"] == platform].to_dict("records")

    def steam_games(self) -> list[dict]:
        return [to_doc(r, ("id", "name", "description", "released")) for r in self._rows("steam")]

    def roblox_games(self, ids: list[int]) -> list[dict]:
        wanted = set(ids)
        return [to_doc(r, ("id", "description", "created")) for r in self._rows("roblox") if int(r["id"]) in wanted]
