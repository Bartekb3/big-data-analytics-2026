TRAILING_DAYS = 7
SUNDAY, SATURDAY = 1, 7
MIN_HISTORY_HOURS = 24


def add_trailing_mean(df):

    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    window = (
        Window
        .partitionBy("id")
        .orderBy(F.col("hour_ts").cast("long"))
        .rangeBetween(-TRAILING_DAYS * 24 * 60 * 60, -1)
    )
    return df.withColumn(
        "trailing_mean", F.mean(F.log1p(F.col("players"))).over(window)
    )


def add_history_hours(df):

    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    return df.withColumn(
        "history_hours",
        (
            (
                F.col("hour_ts")
                - F.min(F.when(F.col("players").isNotNull(), F.col("hour_ts"))).over(
                    Window.partitionBy("id").orderBy("hour_ts")
                )
            ).cast("long")
            / (60 * 60)
        ).cast("int"),
    )


def add_time_features(df):
    from pyspark.sql import functions as F

    return df.withColumn(
        "is_weekend",
        F.when(F.dayofweek("hour_ts").isin([SUNDAY, SATURDAY]), 1).otherwise(0),
    ).withColumn("hour", F.hour("hour_ts"))


def select_training_rows(df, start, end):
    from pyspark.sql import functions as F

    return df.where(
        (F.col("hour_ts") >= start)
        & (F.col("hour_ts") < end)
        & (F.col("players").isNotNull())
        & (F.col("history_hours") >= MIN_HISTORY_HOURS)
        & (F.col("trailing_mean").isNotNull())
    )


def training_rows(hourly, start, end):

    df = add_history_hours(hourly)
    df = add_time_features(df)
    df = add_trailing_mean(df)
    df = select_training_rows(df, start, end)

    return df
