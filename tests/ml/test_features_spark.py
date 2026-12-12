import math
from datetime import UTC, datetime, timedelta

import pytest
from gametrend.ml.features import (
    add_history_hours,
    add_time_features,
    add_trailing_mean,
    select_training_rows,
    training_rows,
)

pytestmark = pytest.mark.spark


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("ml-features-test")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


def at(day, hour):
    return datetime(2026, 11, day, hour, tzinfo=UTC)


def trailing_means(spark, rows):
    df = spark.createDataFrame(rows, "id long, hour_ts timestamp, players int")
    result = add_trailing_mean(df).orderBy("id", "hour_ts").collect()
    return [row["trailing_mean"] for row in result]


def history_hours(spark, rows):
    df = spark.createDataFrame(rows, "id long, hour_ts timestamp, players int")
    result = add_history_hours(df).orderBy("id", "hour_ts").collect()
    return [row["history_hours"] for row in result]


def time_features(spark, rows):
    df = spark.createDataFrame(rows, "id long, hour_ts timestamp, players int")
    result = add_time_features(df).orderBy("id", "hour_ts").collect()
    return [(row["is_weekend"], row["hour"]) for row in result]


def test_current_hour_is_not_in_the_mean(spark):
    rows = [(1, at(6, 10), 100), (1, at(6, 11), 100), (1, at(6, 12), 1000)]
    assert trailing_means(spark, rows)[2] == pytest.approx(math.log1p(100))


def test_first_hour_has_no_mean(spark):
    rows = [(1, at(6, 10), 100)]
    assert trailing_means(spark, rows)[0] is None


def test_two_games_do_not_mix(spark):
    rows = [
        (1, at(6, 9), 100),
        (2, at(6, 10), 200),
        (1, at(6, 11), 300),
        (2, at(6, 11), 400),
        (1, at(6, 12), 500),
        (2, at(6, 12), 600),
    ]
    assert trailing_means(spark, rows) == [
        None,
        pytest.approx(math.log1p(100)),
        pytest.approx((math.log1p(100) + math.log1p(300)) / 2),
        None,
        pytest.approx(math.log1p(200)),
        pytest.approx((math.log1p(200) + math.log1p(400)) / 2),
    ]


def test_max_7_days_past(spark):
    rows = [
        (1, at(1, 10), 100),
        (1, at(7, 10), 150),
        (1, at(8, 10), 200),
        (1, at(9, 10), 250),
    ]
    assert trailing_means(spark, rows) == [
        None,
        pytest.approx(math.log1p(100)),
        pytest.approx((math.log1p(100) + math.log1p(150)) / 2),
        pytest.approx((math.log1p(150) + math.log1p(200)) / 2),
    ]


def test_hours_from_first_read(spark):
    rows = [(1, at(6, 10), 100), (1, at(6, 11), 150)]
    assert history_hours(spark, rows) == [0, 1]


def test_history_counts_time_not_rows(spark):
    rows = [(1, at(6, 10), 100), (1, at(6, 11), 100), (1, at(7, 10), 100)]
    assert history_hours(spark, rows) == [0, 1, 24]


def test_history_starts_at_first_player_count(spark):
    rows = [(1, at(6, 10), None), (1, at(7, 9), 5), (1, at(7, 10), 5)]
    assert history_hours(spark, rows) == [None, 0, 1]


def test_missing_players_do_not_reset_history(spark):
    rows = [(1, at(6, 10), 5), (1, at(7, 10), None), (1, at(7, 11), 5)]
    assert history_hours(spark, rows) == [0, 24, 25]


def test_history_of_two_games_does_not_mix(spark):
    rows = [
        (2, at(6, 11), 50),
        (1, at(6, 10), 100),
        (2, at(6, 12), 50),
        (1, at(6, 11), 100),
    ]
    assert history_hours(spark, rows) == [0, 1, 0, 1]


def test_weekend_and_hour_at_day_boundaries(spark):
    rows = [
        (1, at(6, 10), 1),  # piątek
        (1, at(6, 23), 1),  # koniec piątku
        (1, at(7, 0), 1),  # początek soboty
        (1, at(8, 23), 1),  # koniec niedzieli
        (1, at(9, 0), 1),  # początek poniedziałku
    ]
    assert time_features(spark, rows) == [(0, 10), (0, 23), (1, 0), (1, 23), (0, 0)]


TRAINING_COLUMNS = (
    "id long, hour_ts timestamp, players int, history_hours int, trailing_mean double"
)


def selected_players(spark, rows, start=at(6, 0), end=at(7, 0)):
    """Players of the rows that are kept; every test row has its own players value."""
    df = spark.createDataFrame(rows, TRAINING_COLUMNS)
    return sorted(row["players"] for row in select_training_rows(df, start, end).collect())


def test_keeps_a_complete_row(spark):
    rows = [(1, at(6, 10), 5, 30, 1.0)]
    assert selected_players(spark, rows) == [5]


def test_window_includes_start_and_excludes_end(spark):
    rows = [
        (1, at(5, 23), 1, 30, 1.0),  # przed start
        (1, at(6, 0), 2, 30, 1.0),  # równo start
        (1, at(6, 23), 3, 30, 1.0),  # ostatnia godzina okna
        (1, at(7, 0), 4, 30, 1.0),  # równo end
    ]
    assert selected_players(spark, rows) == [2, 3]


def test_needs_24_hours_of_history(spark):
    rows = [
        (1, at(6, 10), 1, 23, 1.0),
        (1, at(6, 11), 2, 24, 1.0),
        (1, at(6, 12), 3, None, 1.0),
    ]
    assert selected_players(spark, rows) == [2]


def test_drops_rows_without_players(spark):
    rows = [(1, at(6, 10), None, 30, 1.0), (1, at(6, 11), 7, 30, 1.0)]
    assert selected_players(spark, rows) == [7]


def test_drops_rows_without_trailing_mean(spark):
    rows = [(1, at(6, 10), 1, 30, None), (1, at(6, 11), 2, 30, 1.0)]
    assert selected_players(spark, rows) == [2]


def hourly_rows(game, first, hours, players, missing=()):
    """One row per hour from `first`; the hours listed in `missing` have no players."""
    rows = []
    for i in range(hours):
        ts = first + timedelta(hours=i)
        rows.append((game, ts, None if ts in missing else players))
    return rows


def training_summary(spark, rows, start, end):
    """Per game: (number of training rows, smallest history_hours, set of trailing means rounded)."""
    df = spark.createDataFrame(rows, "id long, hour_ts timestamp, players int")
    result = training_rows(df, start, end).collect()
    summary = {}
    for game in sorted({row["id"] for row in result}):
        own = [row for row in result if row["id"] == game]
        summary[game] = (
            len(own),
            min(row["history_hours"] for row in own),
            {round(row["trailing_mean"], 6) for row in own},
        )
    return summary


def test_old_game_trains_on_last_7_days_with_full_history(spark):
    rows = hourly_rows(1, at(1, 0), 14 * 24, 100)  # 1.11-14.11
    count, min_history, means = training_summary(spark, rows, at(8, 0), at(15, 0))[1]
    assert count == 7 * 24  # dni 1-7 są tylko historią średniej
    assert min_history == 7 * 24
    assert means == {round(math.log1p(100), 6)}


def test_new_game_waits_24_hours_and_skips_missing_players(spark):
    rows = hourly_rows(2, at(11, 0), 4 * 24, 50, missing={at(12, 10)})  # 11.11-14.11
    count, min_history, means = training_summary(spark, rows, at(8, 0), at(15, 0))[2]
    assert count == 4 * 24 - 24 - 1  # bez pierwszej doby i bez godziny bez graczy
    assert min_history == 24
    assert means == {round(math.log1p(50), 6)}


def test_games_outside_the_window_are_not_trained(spark):
    rows = hourly_rows(1, at(1, 0), 14 * 24, 100) + hourly_rows(3, at(1, 0), 3 * 24, 10)  # gra 3 zniknęła 4.11
    assert set(training_summary(spark, rows, at(8, 0), at(15, 0))) == {1}
