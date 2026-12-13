from datetime import datetime, timezone

import pytest

from gametrend.demo import cli


def test_parse_until_needs_a_time_zone():
    assert cli.parse_until("2026-11-08T19:00:00Z") == datetime(2026, 11, 8, 19, tzinfo=timezone.utc)
    assert cli.parse_until("2026-11-08T20:00:00+01:00") == datetime(2026, 11, 8, 19, tzinfo=timezone.utc)
    with pytest.raises(ValueError, match="time zone"):
        cli.parse_until("2026-11-08T19:00:00")


def test_until_and_days_exclude_each_other():
    assert cli.parse_args(["backfill"]).days == 3
    assert cli.parse_args(["backfill"]).no_matching is False
    assert cli.parse_args(["backfill", "--no-matching"]).no_matching is True
    with pytest.raises(SystemExit):
        cli.parse_args(["backfill", "--until", "2026-11-08T19:00:00Z", "--days", "2"])


def test_missing_mongo_uri_is_an_error(monkeypatch):
    monkeypatch.delenv("MONGO_URI", raising=False)
    assert cli.main(["backfill"]) == 1


def test_match_command_needs_only_the_archive_path():
    from gametrend.demo.cli import parse_args
    args = parse_args(["match", "--raw", "x/raw"])
    assert (args.command, args.raw) == ("match", "x/raw")
