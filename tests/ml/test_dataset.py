"""Archive -> hourly rows, 5-minute buckets and game metadata (gametrend.ml.dataset), without files."""

from datetime import datetime, timedelta, timezone

import pytest

from gametrend.batch.hourly import aggregate_game
from gametrend.common.kafka_contract import parse_utc
from gametrend.ml.dataset import (EVENT_FIELDS, LatestMeta, _real_dates, aggregate_window, build, hourly_event,
                                  parse_record, windows)

from .helpers import (T0, by_hour, load, record, roblox_games, roblox_item, roblox_votes, steam_appdetails,
                      steam_players, synthetic_archive)

UTC = timezone.utc


# ------------------------------------------------------------------ parse_record


def test_roblox_games_fixture_gives_game_and_meta_events_at_request_time():
    rec = record("roblox_games", T0, load("roblox_games"))
    events, counts = parse_record("roblox_games", rec)
    n = len(load("roblox_games")["data"])
    assert sorted(e["kind"] for e in events) == ["game"] * n + ["meta"] * n
    assert {e["ts"] for e in events} == {"2026-11-06T20:00:00.000Z"}
    assert +counts == {"records": 1, "events": 2 * n}


def test_steam_players_takes_the_appid_from_the_recorded_url():
    events, counts = parse_record("steam_players", steam_players(T0, 730, 1234))
    assert events == [{"kind": "players", "ts": "2026-11-06T20:00:00.000Z", "id": 730, "players": 1234}]
    assert counts["events"] == 1


def test_steam_appdetails_fixture_gives_a_meta_event():
    body = load("steam_appdetails")
    appid = int(next(iter(body)))
    rec = record("steam_appdetails", T0, body, f"https://store.steampowered.com/api/appdetails?appids={appid}")
    events, _ = parse_record("steam_appdetails", rec)
    assert [(e["kind"], e["id"]) for e in events] == [("meta", appid)]
    assert "genres" in events[0] and "name" in events[0]


def test_steam_without_stats_gives_no_event_and_no_drop():
    rec = record("steam_players", T0, {"response": {"result": 42}},
                 "https://api.steampowered.com/x/?appid=5", status=404)
    events, counts = parse_record("steam_players", rec)
    assert events == [] and +counts == {"records": 1}


def test_steam_url_without_appid_is_dropped():
    rec = record("steam_players", T0, {"response": {"player_count": 3, "result": 1}}, "https://x.test/?foo=1")
    events, counts = parse_record("steam_players", rec)
    assert events == [] and counts["dropped"] == 1


def test_attempt_without_data_is_unusable():
    rec = record("roblox_games", T0, {"errors": [{"code": 0}]}, status=429)
    events, counts = parse_record("roblox_games", rec)
    assert events == [] and +counts == {"records": 1, "unusable": 1}


def test_event_failing_the_contract_is_counted_invalid_not_kept():
    item = roblox_item(5, 10, 100)
    del item["visits"]
    events, counts = parse_record("roblox_games", roblox_games(T0, [item]))
    assert [e["kind"] for e in events] == ["meta"]
    assert counts["invalid"] == 1 and counts["events"] == 1


def test_unparseable_unit_is_counted_dropped():
    events, counts = parse_record("roblox_votes", roblox_votes(T0, 5, 1, 2) | {"body": {"data": [{"upVotes": 1}]}})
    assert events == [] and counts["dropped"] == 1


def test_impossible_date_is_not_real():
    assert _real_dates({"ts": "2026-11-06T20:00:00.000Z", "released": "2025-03-03"})
    assert not _real_dates({"ts": "2026-02-30T20:00:00.000Z"})
    assert not _real_dates({"ts": "2026-11-06T20:00:00.000Z", "released": "2025-02-30"})


def test_feed_without_hourly_fields_is_refused():
    with pytest.raises(ValueError):
        parse_record("roblox_sorts", record("roblox_sorts", T0, {"sorts": []}))


# ------------------------------------------------------------------ events and metadata


def test_hourly_event_keeps_the_fields_aggregate_game_reads():
    game = {"kind": "game", "ts": "2026-11-06T20:01:00.000Z", "id": 1, "playing": 4, "visits": 9,
            "favorites": 1, "updated": "2026-11-01T08:00:00.000Z"}
    ev = dict(zip(EVENT_FIELDS, hourly_event(game)))
    assert ev == {"kind": "game", "ts": datetime(2026, 11, 6, 20, 1, tzinfo=UTC), "playing": 4, "players": None,
                  "visits": 9, "updated": datetime(2026, 11, 1, 8, tzinfo=UTC), "up": None, "down": None}
    assert hourly_event({"kind": "meta", "ts": game["ts"], "id": 1, "name": "x"}) is None


def meta(ts: str, name: str, **extra) -> dict:
    return {"kind": "meta", "ts": ts, "id": 1, "name": name, **extra}


def test_latest_meta_keeps_the_newest_observation_and_the_first_of_equal_ones():
    latest = LatestMeta()
    latest.add("roblox", meta("2026-11-06T20:00:00.000Z", "a", genre_l1="RPG"))
    latest.add("roblox", meta("2026-11-06T21:00:00.000Z", "b"))
    latest.add("roblox", meta("2026-11-06T21:00:00.000Z", "c"))
    latest.add("roblox", meta("2026-11-06T19:00:00.000Z", "d"))
    (row,) = latest.rows()
    # the whole field set of the newest version, as speed's upsert ($unset of absent fields)
    assert row == {"platform": "roblox", "id": 1, "observed_at": datetime(2026, 11, 6, 21, tzinfo=UTC), "name": "b"}


def test_latest_meta_rows_use_games_field_names_and_types():
    latest = LatestMeta()
    latest.add("steam", meta("2026-11-06T20:00:00.000Z", "CS", genres=["Action"], released="2025-03-03",
                             short_description="about"))
    latest.add("roblox", meta("2026-11-06T20:00:00.000Z", "R", created="2020-01-01T00:00:00.000Z"))
    rows = latest.rows()
    assert [r["platform"] for r in rows] == ["roblox", "steam"]
    assert rows[0]["created"] == datetime(2020, 1, 1, tzinfo=UTC)
    assert rows[1]["description"] == "about" and "short_description" not in rows[1]
    assert rows[1]["released"] == datetime(2025, 3, 3, tzinfo=UTC)


# ------------------------------------------------------------------ windows and aggregation


def test_windows_cut_consecutive_hours():
    w = windows(T0, T0 + timedelta(hours=4), 2)
    assert [len(x) for x in w] == [2, 2, 1]
    assert w[1][0] == T0 + timedelta(hours=2)
    with pytest.raises(ValueError):
        windows(T0, T0, 0)


def tup(kind, at, playing=None, players=None, visits=None, up=None, down=None):
    updated = datetime(2026, 11, 1, tzinfo=UTC) if kind == "game" else None
    return (kind, at, playing, players, visits, updated, up, down)


def test_aggregate_window_matches_aggregate_game_and_keeps_buckets_of_the_window_only():
    h = T0 + timedelta(hours=1)
    tuples = [tup("game", T0 + timedelta(minutes=58), 5, visits=100),  # predecessor hour
              tup("game", h + timedelta(minutes=2), 7, visits=130),
              tup("game", h + timedelta(minutes=2), 7, visits=130),  # exact copy
              tup("game", h + timedelta(minutes=4), 9, visits=150),
              tup("votes", h + timedelta(minutes=3), up=10, down=2)]
    hourly, buckets = aggregate_window({("roblox", 1): tuples}, [h])
    expected = aggregate_game([dict(zip(EVENT_FIELDS, t)) for t in dict.fromkeys(tuples)], [h])
    assert hourly == [{"platform": "roblox", "id": 1, **expected[0]}]
    assert hourly[0]["new_visits"] == 50 and hourly[0]["players"] == 9
    assert buckets == [{"platform": "roblox", "id": 1, "ts": h, "observed_at": h + timedelta(minutes=4),
                        "players": 9, "visits": 150}]


def test_steam_bucket_has_no_visits():
    _, buckets = aggregate_window({("steam", 730): [tup("players", T0, players=3)]}, [T0])
    assert buckets[0]["players"] == 3 and buckets[0]["visits"] is None


# ------------------------------------------------------------------ build


def run(records, window_hours, hours=10):
    hourly, buckets, days = [], [], []
    result = build(by_hour(records), T0, T0 + timedelta(hours=hours - 1), window_hours,
                   lambda h, b: (hourly.extend(h), buckets.extend(b)),
                   lambda day, counts: days.append((day, dict(counts))))
    return hourly, buckets, days, result


def key(row):
    return (row["platform"], row["id"], row.get("hour_ts") or row["ts"])


@pytest.mark.parametrize("window_hours", [1, 2, 3, 4, 7])
def test_windowed_build_equals_one_window_over_everything(window_hours):
    records = synthetic_archive()
    whole_h, whole_b, _, whole = run(records, window_hours=100)
    part_h, part_b, _, part = run(records, window_hours)
    assert sorted(part_h, key=key) == sorted(whole_h, key=key)
    assert sorted(part_b, key=key) == sorted(whole_b, key=key)
    assert part.games == whole.games and part.counts == whole.counts
    assert any("new_visits" in r for r in whole_h) and any("up" in r for r in whole_h)


def test_build_counts_reports_days_and_takes_the_latest_metadata():
    records = synthetic_archive()
    hourly, _, days, result = run(records, window_hours=3)
    assert [d for d, _ in days] == [T0.date(), T0.date() + timedelta(days=1)]  # 20:00-05:59 crosses midnight
    assert sum(c["records"] for _, c in days) == len(records)
    assert result.counts["steam_players"]["events"] == 120
    assert result.first_request == records[0][1]["requested_at"]
    assert result.last_request == records[-1][1]["requested_at"]
    names = {(g["platform"], g["id"]): g["name"] for g in result.games}
    assert names == {("roblox", 101): "New name", ("roblox", 102): "New name", ("steam", 730): "CS"}
    assert result.late_events == 0
    assert {r["hour_ts"] for r in hourly if r["platform"] == "steam"} == {T0 + timedelta(hours=i) for i in range(10)}


def test_event_of_an_already_aggregated_hour_is_counted_late_and_left_out():
    late = steam_players(T0 + timedelta(minutes=10), 730, 99)
    table = {T0: [("steam_players", steam_players(T0, 730, 5))],
             T0 + timedelta(hours=1): [("steam_players", late)]}  # filed under a later hour than its time
    hourly = []
    result = build(lambda h: table.get(h, []), T0, T0 + timedelta(hours=1), 1,
                   lambda h, b: hourly.extend(h))
    assert result.late_events == 1
    assert [(r["hour_ts"], r["players"]) for r in hourly] == [(T0, 5)]


def test_steam_appdetails_in_the_archive_becomes_a_games_row():
    records = [("steam_appdetails", steam_appdetails(T0, 730, "CS", ["Action"]))]
    _, _, _, result = run(records, window_hours=2, hours=1)
    assert result.games[0]["genres"] == ["Action"]
    assert result.games[0]["released"] == datetime(2025, 3, 3, tzinfo=UTC)


def test_on_events_gets_each_windows_valid_events_after_its_rows():
    records = synthetic_archive(hours=4)
    calls, seen = [], []
    build(by_hour(records), T0, T0 + timedelta(hours=3), 2, lambda h, b: calls.append("window"),
          on_events=lambda hours, events: (calls.append("events"), seen.append((hours, events))))
    assert calls == ["window", "events", "window", "events"]
    assert [hours for hours, _ in seen] == [[T0, T0 + timedelta(hours=1)], [T0 + timedelta(hours=2), T0 + timedelta(hours=3)]]
    events = [e for _, evs in seen for e in evs]
    expected = [e for feed, rec in records for e in parse_record(feed, rec)[0]]
    assert sorted(map(repr, (e for _, e in events))) == sorted(map(repr, expected))
    assert {p for p, _ in events} == {"roblox", "steam"} and any(e["kind"] == "meta" for _, e in events)
    for hours, evs in seen:  # every event in its own window
        assert all(hours[0] <= parse_utc(e["ts"]) < hours[-1] + timedelta(hours=1) for _, e in evs)
