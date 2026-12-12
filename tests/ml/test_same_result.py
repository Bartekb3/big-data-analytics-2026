"""The claim of architecture/ml/README.md (Training runs): for the same data and E, the bootstrap run (builder
files) and the daily retraining (MongoDB) give the same model_coeffs and model_health documents, apart from
`source`. Checked with the numpy stand-in fit everywhere, and with the Spark fit in the Spark image."""

import pytest

from gametrend.ml.bootstrap import run as bootstrap_run
from gametrend.ml.retrain import retrain_step
from gametrend.ml.sources import MongoSource

from .training_helpers import E, LAST_HOUR, TRAIN_DAYS, FakeModels, dataset, fake_db, numpy_fit, write_files


def _without_source(doc):
    return None if doc is None else {k: v for k, v in doc.items() if k != "source"}


def _both(tmp_path, fit):
    hourly, buckets, games = dataset()
    write_files(tmp_path / "derived", hourly, buckets, games)
    boot = bootstrap_run(tmp_path / "derived", tmp_path / "bootstrap.json", fit, TRAIN_DAYS, E)

    models = FakeModels()
    report = retrain_step(LAST_HOUR, models, MongoSource(fake_db(hourly, buckets, games)), fit, set())
    assert report.e == E and report.skipped == []
    return boot.results, models.written


def _assert_same(boot, retrain):
    assert [(r.model, r.platform) for r in boot] == [(r.model, r.platform) for r in retrain]
    for b, r in zip(boot, retrain):
        assert (b.coeffs["source"], r.coeffs["source"]) == ("bootstrap", "retrain")
        assert _without_source(b.coeffs) == _without_source(r.coeffs)
        assert _without_source(b.health) == _without_source(r.health)


def test_bootstrap_and_retraining_give_the_same_documents(tmp_path):
    _assert_same(*_both(tmp_path, numpy_fit))


@pytest.mark.spark
def test_same_documents_with_the_spark_fit(tmp_path, spark):
    from gametrend.ml.spark_fit import spark_fit

    _assert_same(*_both(tmp_path, spark_fit(spark)))
