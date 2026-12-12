"""The Spark MLlib fit against the numpy least-squares solution. Runs in the Spark image: pytest -m spark."""

import random

import pytest

from gametrend.ml.training import Skipped, fit_coeffs, Row

from .training_helpers import numpy_fit, utc

pytestmark = pytest.mark.spark


def _data(n=300, seed=1):
    rng = random.Random(seed)
    X, y = [], []
    for i in range(n):
        a, b, onehot = rng.uniform(0, 10), rng.uniform(-5, 5), float(i % 3 == 0)
        X.append([a, b, onehot])
        y.append(1.5 + 2.0 * a - 0.5 * b + 3.0 * onehot + rng.gauss(0, 0.1))
    return X, y


def test_spark_fit_is_ordinary_least_squares(spark):
    from gametrend.ml.spark_fit import spark_fit

    X, y = _data()
    coefs, intercept = spark_fit(spark)(X, y)
    ref_coefs, ref_intercept = numpy_fit(X, y)
    assert coefs == pytest.approx(ref_coefs, rel=1e-6, abs=1e-8)
    assert intercept == pytest.approx(ref_intercept, rel=1e-6, abs=1e-8)


def test_spark_fit_is_repeatable(spark):
    from gametrend.ml.spark_fit import spark_fit

    X, y = _data()
    assert spark_fit(spark)(X, y) == spark_fit(spark)(X, y)


def test_constant_column_is_skipped_before_spark(spark):
    from gametrend.ml.spark_fit import spark_fit

    rows = [Row(1, utc(9, 0), {"a": float(i)}, float(i), 1) for i in range(10)]
    with pytest.raises(Skipped, match="constant"):
        fit_coeffs(rows, ["a", "genre_X"], spark_fit(spark), 1)


def test_numerical_failures_are_recognised():
    from gametrend.ml.spark_fit import is_numerical_failure

    assert is_numerical_failure(RuntimeError("org.apache.spark.ml.optim.SingularMatrixException: matrix is singular"))
    assert not is_numerical_failure(RuntimeError("An error occurred while calling readRDDFromFile"))
