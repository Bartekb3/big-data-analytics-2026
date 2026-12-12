"""Backfill run (gametrend.demo.run): T0 rules, the empty-database check, what is read and written."""

from datetime import timedelta

import pytest
from pymongo import ReplaceOne, UpdateOne

from gametrend.batch.mongo import GAME_METRICS_HOURLY
from gametrend.demo.run import (MOCK_START_OFFSET, BackfillError, archive_hours, default_until, run_backfill,
                                window_ops)
from gametrend.speed.writes import GAME_METRICS, GAMES
from tests.ml.helpers import T0, by_hour, synthetic_archive
from tests.speed.helpers import model_doc

H = timedelta(hours=1)
ARCHIVE = [T0 + i * H for i in range(10)]  # synthetic_archive's hours


class FakeStore:
    def __init__(self, empty=True, models=()):
        self.empty, self.models, self.results = empty, list(models), []

    def is_empty(self):
        return self.empty

    def read_models(self):
        return list(self.models)

    def write(self, result):
        self.results.append(result)
        return {c: len(ops) for c, ops in window_ops(result).items()}


class Log:
    def __init__(self):
        self.infos, self.warnings = [], []

    def info(self, msg, *args):
        self.infos.append(msg % args)

    def warning(self, msg, *args):
        self.warnings.append(msg % args)


def ticks():
    t = [0.0]

    def timer():
        t[0] += 1.0
        return t[0]
    return timer


def test_default_until_is_days_after_the_first_hour():
    assert default_until(T0) == T0 + timedelta(days=3)
    assert default_until(T0, 1) == T0 + timedelta(days=1)
    with pytest.raises(ValueError):
        default_until(T0, 0)


def test_archive_hours_before_t0():
    assert archive_hours(ARCHIVE, T0 + 4 * H) == (T0, T0 + 3 * H)
    assert archive_hours(ARCHIVE, T0 + 30 * H) == (T0, T0 + 9 * H)  # T0 after the archive: everything
    with pytest.raises(BackfillError, match="full hour"):
        archive_hours(ARCHIVE, T0 + timedelta(minutes=90))
    with pytest.raises(BackfillError, match="no hour before"):
        archive_hours(ARCHIVE, T0)


def test_run_reads_only_hours_before_t0_and_writes_every_window():
    records = synthetic_archive()
    until = T0 + 4 * H
    store, log = FakeStore(models=[model_doc()]), Log()
    report = run_backfill(by_hour(records), ARCHIVE, until, store, window_hours=1, timer=ticks(), logger=log)
    assert [r.hours for r in store.results] == [[T0 + i * H] for i in range(4)]
    observed = [u.event.observed_at for r in store.results for u in r.updates]
    assert observed and max(observed) < until
    assert all(row["hour_ts"] < until for r in store.results for row in r.hourly)
    assert report.windows == 4 and report.events == sum(r.events for r in store.results)
    assert report.written[GAME_METRICS] == sum(len(r.updates) + len(r.votes) for r in store.results)
    assert report.models[("projection_3h", "roblox")].startswith("retrain")
    assert len(log.infos) == 4 and log.warnings == []
    assert f"REPLAY_A0={(until + MOCK_START_OFFSET).isoformat()}" in report.format()


def test_a_database_with_data_is_refused_before_reading():
    def read_hour(_h):
        raise AssertionError("nothing may be read")
    with pytest.raises(BackfillError, match="reset the storage"):
        run_backfill(read_hour, ARCHIVE, T0 + 2 * H, FakeStore(empty=False), timer=ticks(), logger=Log())


def test_an_invalid_model_is_warned_and_not_used():
    broken = model_doc(platform="steam", coeffs={"level": 1.0})
    broken["preprocessing"]["features"].append("level_24h")  # without a coefficient
    log = Log()
    store = FakeStore(models=[broken])
    report = run_backfill(by_hour(synthetic_archive()), ARCHIVE, T0 + 2 * H, store, timer=ticks(), logger=log)
    assert len(log.warnings) == 1 and "projection_3h/steam" in log.warnings[0]
    assert report.invalid_models and not any("projection_3h" in u.scores for r in store.results for u in r.updates)


def test_window_ops_use_speed_and_batch_operations():
    store = FakeStore(models=[model_doc()])
    run_backfill(by_hour(synthetic_archive()), ARCHIVE, T0 + 3 * H, store, timer=ticks(), logger=Log())
    ops = {c: [op for r in store.results for op in window_ops(r)[c]] for c in (GAME_METRICS_HOURLY, GAME_METRICS, GAMES)}
    assert ops[GAME_METRICS_HOURLY] and all(isinstance(op, ReplaceOne) for op in ops[GAME_METRICS_HOURLY])
    assert ops[GAME_METRICS] and all(isinstance(op, UpdateOne) for op in ops[GAME_METRICS])
    assert ops[GAMES] and all(isinstance(op, UpdateOne) for op in ops[GAMES])
