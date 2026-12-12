from datetime import date, timedelta

from gametrend.common.features import EXPECTED_PLAYERS, PROJECTION_3H
from gametrend.ml.retrain import RetrainReport, platform_days, retrain_step
from gametrend.ml.sources import MongoSource
from gametrend.ml.training import PAIRS, day_end

from .training_helpers import E, LAST_HOUR, TRAIN_DAYS, FakeModels, dataset, fake_db, numpy_fit, utc

H = timedelta(hours=1)


class Log:
    def __init__(self):
        self.warnings = []

    def warning(self, msg, *args):
        self.warnings.append(msg % args)


class CountingSource:
    def __init__(self, inner):
        self.inner, self.loads = inner, 0

    def load(self, ranges):
        self.loads += 1
        return self.inner.load(ranges)


def _source(**kw):
    return CountingSource(MongoSource(fake_db(*dataset(**kw))))


def test_no_hourly_aggregates_yet():
    r = retrain_step(None, FakeModels(), _source(), numpy_fit, set())
    assert r.e is None and r.format() == "retrain: no hourly aggregates yet"


def test_trains_every_pair_once_per_evaluation_day():
    models, source, log = FakeModels(), _source(), Log()
    r = retrain_step(LAST_HOUR, models, source, numpy_fit, set(), logger=log)
    assert r.e == E and r.trained == list(PAIRS) and r.skipped == [] and log.warnings == []
    assert {w.coeffs["source"] for w in models.written} == {"retrain"}
    assert all(w.coeffs["train_from"] == utc(6, 0) and w.coeffs["train_to"] == utc(9, 0) for w in models.written)
    again = retrain_step(LAST_HOUR, models, source, numpy_fit, set(), logger=log)
    assert again.note == "up to date" and source.loads == 1 and len(models.written) == 3


def test_waits_until_three_hours_after_e_are_closed():
    models = FakeModels()
    r = retrain_step(utc(11, 1), models, _source(), numpy_fit, set())  # closed hours end at 11 Nov 02:00
    assert r.e == date(2026, 11, 9)  # 10 Nov not ready; 9 Nov is the latest possible E
    assert all(w.coeffs["trained_at"] == day_end(date(2026, 11, 9)) for w in models.written)


def test_only_missing_pairs_are_trained():
    done = {(m, p, "retrain", day_end(E)) for m, p in PAIRS if p == "roblox"}
    models = FakeModels(done)
    r = retrain_step(LAST_HOUR, models, _source(), numpy_fit, set())
    assert r.trained == [(PROJECTION_3H, "steam")]


def test_incomplete_evaluation_day_waits_and_warns_once():
    source = _source(skip_hours={utc(10, h) for h in range(8)})  # 16 hours on E
    models, log, warned = FakeModels(), Log(), set()
    for _ in range(3):
        r = retrain_step(LAST_HOUR, models, source, numpy_fit, warned, logger=log)
    assert r.trained == [] and len(r.skipped) == 3 and models.written == []
    assert len(log.warnings) == 3  # one per pair, not per cycle
    assert "evaluation day 2026-11-10 is incomplete" in log.warnings[0]
    assert "waiting" in r.format()


def test_a_skipped_pair_is_retried_and_does_not_block_the_others():
    models, log = FakeModels(), Log()
    r = retrain_step(LAST_HOUR, models, _source(), numpy_fit, set(), min_rows=750, logger=log)
    assert r.trained == [(PROJECTION_3H, "roblox")]
    assert [(m, p) for m, p, _ in r.skipped] == [(EXPECTED_PLAYERS, "roblox"), (PROJECTION_3H, "steam")]
    r2 = retrain_step(LAST_HOUR, models, _source(), numpy_fit, set(), min_rows=500, logger=log)
    assert r2.trained == [(EXPECTED_PLAYERS, "roblox"), (PROJECTION_3H, "steam")]


def test_platform_days_rules():
    full = {utc(d, h) for d in range(6, 12) for h in range(24)}
    assert platform_days(full, E, 20) == (TRAIN_DAYS, "")
    days, why = platform_days({h for h in full if h.date() >= date(2026, 11, 9)}, E, 20)
    assert days is None and "fewer than 2" in why
    days, why = platform_days({h for h in full if h < utc(11, 2)}, E, 20)
    assert days is None and "hours after" in why
    # incomplete training days drop out of the window
    days, _ = platform_days({h for h in full if h.date() != date(2026, 11, 7)}, E, 20)
    assert days == [date(2026, 11, 6), date(2026, 11, 8), date(2026, 11, 9)]


def test_report_format():
    assert RetrainReport(e=E, trained=[(PROJECTION_3H, "steam")]).format() == \
        "retrain: E=2026-11-10 trained projection_3h/steam"


def test_an_infrastructure_error_of_the_fit_fails_the_step():
    """So the batch loop logs the step failure and checks the SparkSession, and nothing is written."""
    import pytest

    def spark_down(X, y):
        raise RuntimeError("Py4JError")

    models = FakeModels()
    with pytest.raises(RuntimeError):
        retrain_step(LAST_HOUR, models, _source(), spark_down, set())
    assert models.written == []


def test_mongo_store_refuses_a_model_that_does_not_fit_before_touching_the_database():
    import pytest

    from gametrend.common.features import InvalidModel, projection_names
    from gametrend.ml.retrain import MongoModelStore
    from gametrend.ml.training import PairResult

    features = projection_names()
    coeffs = {"model": PROJECTION_3H, "platform": "steam", "source": "retrain", "trained_at": day_end(E),
              "coeffs": {f: 0.0 for f in features}, "preprocessing": {"features": features}}  # no intercept
    store = MongoModelStore(client=None, db=None)  # any database access would raise
    with pytest.raises(InvalidModel, match="intercept"):
        store.write(PairResult(PROJECTION_3H, "steam", coeffs))
