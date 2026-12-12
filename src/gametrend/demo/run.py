"""One backfill run: archive hours up to T0 -> windows -> MongoDB, plus the checks before and the report after.

The orchestration takes its collaborators as arguments (`read_hour`, `store`, `timer`), so it is tested
without files and MongoDB; `MongoBackfillStore` is the thin MongoDB layer and writes with speed's and
batch's own operations (guarded upserts for `game_metrics` and `games`, whole-document upserts for
`game_metrics_hourly`). Design: architecture/demo/README.md. The wall clock is read only for the log.
"""

import logging
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Callable, Iterable

from ..batch.mongo import GAME_METRICS_HOURLY, replace_ops
from ..common.metrics import _check_ts
from ..ml.dataset import build
from ..speed.models import MODEL_COEFFS, MODEL_PROJECTION, select_models
from ..speed.writes import GAME_METRICS, GAMES, meta_op, player_op, votes_op
from .backfill import Backfill, WindowResult

log = logging.getLogger(__name__)

HOUR = timedelta(hours=1)
DEFAULT_DAYS = 3
DEFAULT_WINDOW_HOURS = 1
# The mock's freshness limits of the player and vote feeds are at most 15 min (architecture/mockapi/README.md):
# started at T0 + 15 min, it serves no player or vote observation from before T0, so batch never recomputes
# an hour the backfill wrote
MOCK_START_OFFSET = timedelta(minutes=15)


class BackfillError(Exception):
    pass


def default_until(first_hour: datetime, days: int = DEFAULT_DAYS) -> datetime:
    """T0 = the first archive hour + `days` days."""
    if days < 1:
        raise ValueError(f"days must be at least 1, got {days}")
    return _check_ts(first_hour, "first_hour") + timedelta(days=days)


def archive_hours(hours: Iterable[datetime], until: datetime) -> tuple[datetime, datetime]:
    """(first, last) archive hour to read: every archive hour before T0. T0 must be a full hour after the
    first archive hour."""
    until = _check_ts(until, "until")
    if until.minute or until.second or until.microsecond:
        raise BackfillError(f"T0 must be a full hour, got {until.isoformat()}")
    before = sorted(h for h in hours if h < until)
    if not before:
        raise BackfillError(f"the archive has no hour before T0 {until.isoformat()}")
    return before[0], before[-1]


@dataclass
class RunReport:
    until: datetime
    windows: int = 0
    events: int = 0
    written: dict = field(default_factory=dict)  # collection -> documents written (upserted or modified)
    models: dict = field(default_factory=dict)
    invalid_models: list = field(default_factory=list)
    seconds: float = 0.0

    def format(self) -> str:
        written = ", ".join(f"{n} {c}" for c, n in sorted(self.written.items()))
        return (f"backfill up to {self.until.isoformat()}: {self.windows} windows, {self.events} events, "
                f"written {written} in {self.seconds:.0f} s; start the mock with "
                f"REPLAY_A0={(self.until + MOCK_START_OFFSET).isoformat()}")


def run_backfill(read_hour: Callable[[datetime], Iterable[tuple[str, dict]]], archive: list[datetime],
                 until: datetime, store, window_hours: int = DEFAULT_WINDOW_HOURS,
                 timer=time.monotonic, logger=log) -> RunReport:
    """Backfill MongoDB from the archive hours before `until` (T0).

    `archive`: the hours that have archive files; `read_hour(h)`: (feed, raw record) of hour `h`. `store`:
    is_empty() / read_models() / write(result). Refuses a database that already holds data.
    """
    first, last = archive_hours(archive, until)
    if not store.is_empty():
        raise BackfillError("game_metrics, game_metrics_hourly or games already hold documents: reset the "
                            "storage first (docker compose down -v, then up)")
    models = select_models(store.read_models())
    report = RunReport(_check_ts(until, "until"), models=models.labels, invalid_models=models.invalid)
    for reason in models.invalid:
        logger.warning("model invalid: %s", reason)
    state = Backfill(models)
    pending: list[list[dict]] = []
    start = timer()

    def on_window(hourly_rows, _buckets) -> None:
        pending.append(hourly_rows)

    def on_events(hours, events) -> None:
        t = timer()
        result = state.window(hours, pending.pop(), events)
        counts = store.write(result)
        report.windows += 1
        report.events += result.events
        for collection, n in counts.items():
            report.written[collection] = report.written.get(collection, 0) + n
        logger.info("window %s: %d events, %s (%.1f s)", hours[0].isoformat(), result.events,
                    ", ".join(f"{n} {c}" for c, n in sorted(counts.items())), timer() - t)

    build(read_hour, first, last, window_hours, on_window, on_events=on_events)
    report.seconds = timer() - start
    return report


def window_ops(result: WindowResult) -> dict[str, list]:
    """The write operations of one window per collection, built by speed's and batch's functions."""
    return {
        GAME_METRICS_HOURLY: replace_ops(result.hourly),
        GAME_METRICS: [player_op(u) for u in result.updates] + [votes_op(v) for v in result.votes],
        GAMES: [meta_op(m) for m in result.metas],
    }


class MongoBackfillStore:
    """MongoDB layer of the backfill. Hourly documents first, so a stopped run never leaves 5-minute
    documents of an hour without its hourly one."""

    COLLECTIONS = (GAME_METRICS_HOURLY, GAME_METRICS, GAMES)

    def __init__(self, db):
        self.db = db

    def is_empty(self) -> bool:
        return all(self.db[c].find_one({}, {"_id": 1}) is None for c in self.COLLECTIONS)

    def read_models(self) -> list[dict]:
        return list(self.db[MODEL_COEFFS].find({}, MODEL_PROJECTION))

    def write(self, result: WindowResult) -> dict[str, int]:
        from pymongo.errors import BulkWriteError

        from ..speed.writes import WriteFailed, summarize

        counts = {}
        for collection, ops in window_ops(result).items():
            if not ops:
                counts[collection] = 0
                continue
            try:
                summary = summarize(self.db[collection].bulk_write(ops, ordered=False).bulk_api_result)
            except BulkWriteError as exc:
                try:
                    summary = summarize(exc.details)
                except WriteFailed as failed:
                    raise failed from exc
            counts[collection] = summary["upserted"] + summary["modified"]
        return counts
