"""Fast backfill: what speed and batch would have written to MongoDB up to T0, in one pass over the archive.

Pure logic, no MongoDB or files (run.py does the I/O). Design: architecture/demo/README.md. Per window of
archive hours (gametrend.ml.dataset.build gives its hourly rows and its events):

- `game_metrics_hourly`: the window's hourly rows, computed by batch's `aggregate_game` (through ml.dataset);
- `game_metrics`: the window's events reduced and scored with speed's functions (`reduce_players`,
  `score_players`, `reduce_votes`), the window being one micro-batch; the history speed would read from
  MongoDB is kept here in memory (the last HISTORY_KEEP of chosen buckets);
- `games`: speed's `reduce_metas`;
- the trend score context: `games` values seen so far and the trailing window from the hourly rows seen so
  far (common `HourlyHistory.trailing`, the function speed's aggregation is tested against).

One difference from a live run, on purpose: every hour before a bucket's hour already has its hourly row
(live, batch writes an hour some time after it closes, so the trailing window of the first minutes of an hour
can miss the latest hours). Everything else equals speed processing the same events.
"""

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from ..common.features import EXPECTED_PLAYERS, TRAILING_WINDOW, HourlyHistory, HourlyPoint
from ..common.metrics import GROWTH_TOLERANCE, MAX_VISIT_GAP, Observation, hour_start
from ..speed.models import ModelSet
from ..speed.parse import MetaEvent, PlayerEvent, VotesEvent, to_event
from ..speed.scoring import (GameKey, PlayerUpdate, game_contexts, reduce_metas, reduce_players, reduce_votes,
                             score_players, to_observation)

HOUR = timedelta(hours=1)
# History speed reads behind a micro-batch: growth and projection references 24 h back (+ tolerance and
# the 5 min between ts and observed_at), the new_visits predecessor 1 h back. Kept with a margin.
HISTORY_KEEP = timedelta(hours=24) + GROWTH_TOLERANCE + MAX_VISIT_GAP + HOUR


@dataclass
class WindowResult:
    """What one window writes: hourly rows (batch), player updates and votes (game_metrics), metas (games)."""

    hours: list[datetime]
    hourly: list[dict]
    updates: list[PlayerUpdate]
    votes: list[VotesEvent]
    metas: list[MetaEvent]
    events: int = 0


def typed_events(events) -> tuple[list[PlayerEvent], list[VotesEvent], list[MetaEvent]]:
    """(platform, contract event) pairs, already valid -> speed's typed events; `sort` is not used by speed."""
    players, votes, metas = [], [], []
    for platform, event in events:
        e = to_event(platform, event)
        if isinstance(e, PlayerEvent):
            players.append(e)
        elif isinstance(e, VotesEvent):
            votes.append(e)
        elif isinstance(e, MetaEvent):
            metas.append(e)
    return players, votes, metas


@dataclass
class Backfill:
    """State carried from window to window. Windows must come in time order without overlap."""

    models: ModelSet
    history: dict[GameKey, list[Observation]] = field(default_factory=lambda: defaultdict(list))
    hourly: dict[int, list[HourlyPoint]] = field(default_factory=lambda: defaultdict(list))  # Roblox
    games: dict[int, tuple[datetime, dict]] = field(default_factory=dict)  # Roblox: id -> (observed_at, values)
    last_hour: datetime | None = None

    def window(self, hours: list[datetime], hourly_rows: list[dict], events) -> WindowResult:
        if not hours:
            raise ValueError("a window needs at least one hour")
        if self.last_hour is not None and hours[0] <= self.last_hour:
            raise ValueError(f"window {hours[0].isoformat()} does not follow {self.last_hour.isoformat()}")
        self.last_hour = hours[-1]
        events = list(events)
        players, votes, metas = typed_events(events)

        metas = reduce_metas(metas)
        self._add_games(metas)
        self._add_hourly(hourly_rows, hours[0])

        reduced = reduce_players(players)
        contexts = game_contexts(reduced, self.models, self._games_values(), self._trailing(reduced))
        updates = score_players(reduced, self.history, contexts)
        self._add_history(reduced, hours[-1] + HOUR)
        return WindowResult(hours, hourly_rows, updates, reduce_votes(votes), metas, len(events))

    def _add_games(self, metas: list[MetaEvent]) -> None:
        for m in metas:
            if m.platform != "roblox":
                continue
            current = self.games.get(m.id)
            if current is None or m.observed_at > current[0]:
                values = {k: m.fields[k] for k in ("created", "genre_l1") if m.fields.get(k) is not None}
                self.games[m.id] = (m.observed_at, values)

    def _games_values(self) -> dict[int, dict]:
        return {gid: values for gid, (_, values) in self.games.items()}

    def _add_hourly(self, rows: list[dict], first_hour: datetime) -> None:
        for row in rows:
            if row["platform"] == "roblox":
                self.hourly[row["id"]].append(HourlyPoint(row["hour_ts"], row.get("players"), row.get("up"),
                                                          row.get("down")))
        oldest = first_hour - TRAILING_WINDOW  # the trailing window of the window's first hour starts here
        for gid in list(self.hourly):
            kept = [p for p in self.hourly[gid] if p.hour_ts >= oldest]
            if kept:
                self.hourly[gid] = kept
            else:
                del self.hourly[gid]

    def _trailing(self, reduced) -> dict[int, dict]:
        """Roblox game -> hour -> Trailing for the hours of its buckets; nothing without an expected model."""
        if self.models.get(EXPECTED_PLAYERS, "roblox") is None:
            return {}
        out = {}
        for (platform, gid), chosen in reduced.items():
            if platform != "roblox":
                continue
            history = HourlyHistory(self.hourly.get(gid, []))
            out[gid] = {h: history.trailing(h) for h in sorted({hour_start(o.bucket) for o, _ in chosen})}
        return out

    def _add_history(self, reduced, end: datetime) -> None:
        for key, chosen in reduced.items():
            self.history[key].extend(to_observation(e) for _, e in chosen)
        oldest = end - HISTORY_KEEP
        for key in list(self.history):
            kept = [o for o in self.history[key] if o.bucket >= oldest]
            if kept:
                self.history[key] = kept
            else:
                del self.history[key]
