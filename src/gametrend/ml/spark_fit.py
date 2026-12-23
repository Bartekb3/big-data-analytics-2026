"""The fit of a training run on Spark MLlib (architecture/ml/README.md#training-runs). Thin I/O.

Plain ordinary least squares: `LinearRegression` with an intercept, no regularisation and the "normal"
solver (exact solution, no iterations). The vectors come ready from training.py in the order of
`preprocessing.features`, so the i-th coefficient belongs to the i-th feature: no one-hot pipeline in
Spark. One partition, so the sums of the normal equations are added in one order and a repeated run gives
the same coefficients.
"""

from .training import Fit, FitFailed

# Java exceptions of a fit that fails because of the data, not because of Spark
NUMERICAL_FAILURES = ("SingularMatrixException", "NotConvergedException")


def is_numerical_failure(exc: Exception) -> bool:
    text = f"{type(exc).__name__}: {exc}"
    return any(name in text for name in NUMERICAL_FAILURES)


def spark_fit(spark) -> Fit:
    """A `fit(X, y) -> (coefficients, intercept)` for training.train_run that runs on `spark`. A numerical
    failure becomes FitFailed (the pair is skipped); anything else propagates."""

    def fit(X: list[list[float]], y: list[float]) -> tuple[list[float], float]:
        import pandas as pd
        from pyspark.ml.feature import VectorAssembler
        from pyspark.ml.regression import LinearRegression

        width = len(X[0])
        cols = [f"c{i}" for i in range(width)]  # positional: feature names may hold any character
        frame = pd.DataFrame(X, columns=cols, dtype="float64")
        frame["label"] = pd.Series(y, dtype="float64")
        df = spark.createDataFrame(frame).repartition(1)
        df = VectorAssembler(inputCols=cols, outputCol="features").transform(df).select("features", "label")
        lr = LinearRegression(featuresCol="features", labelCol="label", fitIntercept=True, regParam=0.0,
                              elasticNetParam=0.0, solver="normal", standardization=False)
        try:
            model = lr.fit(df)
        except Exception as exc:
            if is_numerical_failure(exc):
                raise FitFailed(f"{type(exc).__name__}: {exc}") from exc
            raise
        return [float(c) for c in model.coefficients.toArray()], float(model.intercept)

    return fit
