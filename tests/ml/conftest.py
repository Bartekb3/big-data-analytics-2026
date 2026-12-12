import pytest


@pytest.fixture(scope="session")
def spark():
    """A local SparkSession for the spark-marked tests (Spark image only: pytest -m spark tests/ml)."""
    from pyspark.sql import SparkSession

    session = (SparkSession.builder.master("local[2]").appName("ml-test")
               .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    yield session
    session.stop()
