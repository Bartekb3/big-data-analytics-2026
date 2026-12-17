"""The Parquet master dataset on a real HDFS: the sink writes it there and the hourly step reads it back.

Markers `hdfs` and `spark`: needs `HDFS_URL` (passed to the batch container by the test command) and the Spark
image; skipped without it. Commands: architecture/RUNNING.md#running-tests. Each run writes under its own
temporary HDFS directory and deletes it.
"""

import os
import uuid
from datetime import datetime, timezone

import pytest

from gametrend.batch.aggregate import SparkMaster, _fs_path
from gametrend.batch.config import Settings
from gametrend.batch.sink import run_sink

from .test_aggregate_spark import H, RECORDS, SOURCE_SCHEMA, _by_key

pytestmark = [pytest.mark.hdfs, pytest.mark.spark]


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    session = (SparkSession.builder.master("local[2]").appName("batch-hdfs-test")
               .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    yield session
    session.stop()


@pytest.fixture
def hdfs_dir(spark):
    url = os.environ.get("HDFS_URL")
    if not url:
        pytest.skip("HDFS_URL is not set (architecture/RUNNING.md#running-tests)")
    path = f"{url.rstrip('/')}/tmp/gametrend-test-{uuid.uuid4().hex[:12]}"
    fs, hpath = _fs_path(spark, path)
    try:
        yield path
    finally:
        fs.delete(hpath, True)


def _sink(spark, tmp_path, master_dir, records):
    source_dir = tmp_path / "source"
    spark.createDataFrame(records, SOURCE_SCHEMA).write.mode("append").parquet(str(source_dir))
    source = spark.readStream.schema(SOURCE_SCHEMA).parquet(str(source_dir))
    run_sink(spark, Settings("unused", "unused", str(tmp_path / "checkpoint"), master_dir), source=source)
    return SparkMaster(spark, master_dir)


def test_master_on_hdfs_matches_a_local_master(spark, tmp_path, hdfs_dir):
    empty = SparkMaster(spark, f"{hdfs_dir}/master")
    assert empty.latest_ts() == {} and empty.compute([H]) == []

    master = _sink(spark, tmp_path / "hdfs", f"{hdfs_dir}/master", RECORDS)
    local = _sink(spark, tmp_path / "local", str(tmp_path / "local" / "master"), RECORDS)

    fs, hpath = _fs_path(spark, f"{hdfs_dir}/master")
    assert fs.getUri().getScheme() == "hdfs"
    platforms = sorted(st.getPath().getName() for st in fs.listStatus(hpath) if st.isDirectory())
    assert platforms == ["_spark_metadata", "platform=roblox", "platform=steam"]

    assert master.latest_ts() == {"roblox": datetime(2026, 11, 6, 13, 56, tzinfo=timezone.utc),
                                  "steam": datetime(2026, 11, 7, 0, 10, tzinfo=timezone.utc)}
    assert master.earliest_ts() == local.earliest_ts()
    assert _by_key(master.compute([H])) == _by_key(local.compute([H]))
    assert len(master.compute([H])) == 2
