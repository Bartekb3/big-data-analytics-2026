def read_hourly(spark, db, platform, start, end):
    from pyspark.sql.types import (
        IntegerType,
        LongType,
        StructField,
        StructType,
        TimestampType,
    )

    HOURLY_SCHEMA = StructType([
        StructField("id", LongType(), False),
        StructField("hour_ts", TimestampType(), False),
        StructField("players", IntegerType(), True),
    ])
    docs = db["game_metrics_hourly"].find(
        {"platform": platform, "hour_ts": {"$gte": start, "$lt": end}},
        {"_id": 0, "id": 1, "hour_ts": 1, "players": 1},
    )
    rows = [(int(d["id"]), d["hour_ts"], d.get("players")) for d in docs]
    return spark.createDataFrame(rows, HOURLY_SCHEMA)
