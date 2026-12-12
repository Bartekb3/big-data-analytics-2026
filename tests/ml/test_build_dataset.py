"""Building the dataset files from a small archive on disk (gametrend.ml.build_dataset)."""

import gzip
import json
import logging
from datetime import datetime, timedelta, timezone

import pytest

pq = pytest.importorskip("pyarrow.parquet")

from gametrend.ml import build_dataset, config  # noqa: E402
from gametrend.ml.build_dataset import write_dataset  # noqa: E402

from .helpers import T0, synthetic_archive  # noqa: E402

UTC = timezone.utc


def write_archive(raw, records, broken_line_at=None):
    """Collector layout: raw/<feed>/date=YYYY-MM-DD/HH.jsonl.gz, one record per line."""
    files: dict = {}
    for feed, rec in records:
        at = datetime.fromisoformat(rec["requested_at"].replace("Z", "+00:00"))
        path = raw / feed / f"date={at:%Y-%m-%d}" / f"{at:%H}.jsonl.gz"
        files.setdefault(path, []).append(json.dumps(rec))
    for path, lines in files.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        if path == broken_line_at:
            lines = lines + ["{not json"]
        with gzip.open(path, "wt", encoding="utf-8") as fh:
            fh.write("\n".join(lines) + "\n")


class FakeTimer:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        self.t += 1.0
        return self.t


@pytest.fixture
def archive(tmp_path):
    records = synthetic_archive()
    raw = tmp_path / "raw"
    write_archive(raw, records, broken_line_at=raw / "steam_players" / "date=2026-11-06" / "21.jsonl.gz")
    return raw, records


def test_writes_three_files_and_a_manifest_that_matches_them(archive, tmp_path):
    raw, records = archive
    out = tmp_path / "derived"
    manifest = write_dataset(raw, out, window_hours=4, timer=FakeTimer())

    assert sorted(p.name for p in out.iterdir()) == sorted(
        [config.HOURLY_FILE, config.BUCKETS_FILE, config.GAMES_FILE, config.MANIFEST_FILE])
    assert json.loads((out / config.MANIFEST_FILE).read_text(encoding="utf-8")) == manifest
    tables = {name: pq.read_table(out / f) for name, f in manifest["files"].items()}
    assert {name: t.num_rows for name, t in tables.items()} == manifest["rows"]
    assert manifest["rows"]["games"] == 3
    assert manifest["window_hours"] == 4
    assert manifest["archive"]["first_record"] == records[0][1]["requested_at"]
    assert manifest["archive"]["first_hour"] == T0.isoformat()
    assert manifest["archive"]["last_hour"] == (T0 + timedelta(hours=9)).isoformat()
    assert sum(c["records"] for c in manifest["records"].values()) == len(records)
    assert manifest["unreadable"] == {"broken_lines": 1, "broken_files": 0}
    assert manifest["late_events"] == 0


def test_types_survive_and_missing_stays_null(archive, tmp_path):
    raw, _ = archive
    out = tmp_path / "derived"
    write_dataset(raw, out, timer=FakeTimer())
    hourly = pq.read_table(out / config.HOURLY_FILE).to_pylist()
    steam = [r for r in hourly if r["platform"] == "steam"]
    assert steam and all(r["new_visits"] is None and r["up"] is None for r in steam)  # absent, never 0
    assert isinstance(steam[0]["hour_ts"], datetime) and steam[0]["hour_ts"].tzinfo is not None
    schema = pq.read_schema(out / config.HOURLY_FILE)
    assert str(schema.field("id").type) == "int64" and str(schema.field("players").type) == "int64"
    games = {(g["platform"], g["id"]): g for g in pq.read_table(out / config.GAMES_FILE).to_pylist()}
    assert games[("steam", 730)]["genres"] == ["Action", "Free To Play"]
    assert games[("steam", 730)]["genre_l1"] is None
    assert games[("roblox", 101)]["created"] == datetime(2020, 1, 1, tzinfo=UTC)
    buckets = pq.read_table(out / config.BUCKETS_FILE).column_names
    assert buckets == ["platform", "id", "ts", "observed_at", "players", "visits"]


def test_window_size_does_not_change_the_files(archive, tmp_path):
    raw, _ = archive
    a, b = tmp_path / "a", tmp_path / "b"
    write_dataset(raw, a, window_hours=1, timer=FakeTimer())
    write_dataset(raw, b, window_hours=24, timer=FakeTimer())
    for name in (config.HOURLY_FILE, config.BUCKETS_FILE, config.GAMES_FILE):
        assert pq.read_schema(a / name).equals(pq.read_schema(b / name))
        rows = [sorted(pq.read_table(d / name).to_pylist(), key=lambda r: (r["platform"], r["id"],
                                                                           r.get("hour_ts") or r.get("ts")
                                                                           or r["observed_at"]))
                for d in (a, b)]  # row order follows the windows; the content must not
        assert rows[0] == rows[1]


def test_interrupted_build_leaves_no_manifest_and_no_temporary_files(archive, tmp_path, monkeypatch):
    raw, _ = archive
    out = tmp_path / "derived"
    write_dataset(raw, out, timer=FakeTimer())  # an earlier complete build

    calls = {"n": 0}
    real = build_dataset.AtomicParquet.write

    def failing_write(self, rows):
        calls["n"] += 1
        if calls["n"] == 3:
            raise RuntimeError("interrupted")
        real(self, rows)

    monkeypatch.setattr(build_dataset.AtomicParquet, "write", failing_write)
    with pytest.raises(RuntimeError):
        write_dataset(raw, out, window_hours=2, timer=FakeTimer())
    names = {p.name for p in out.iterdir()}
    assert config.MANIFEST_FILE not in names  # the notebook refuses a directory without a manifest
    assert not any(n.endswith(".tmp") for n in names)


def test_logs_progress_after_each_day(archive, tmp_path, caplog):
    raw, _ = archive
    with caplog.at_level(logging.INFO, logger="gametrend.ml.build_dataset"):
        write_dataset(raw, tmp_path / "derived", timer=FakeTimer())
    day_lines = [r.getMessage() for r in caplog.records if r.getMessage().startswith("2026-11-0")]
    assert [m[:10] for m in day_lines] == ["2026-11-06", "2026-11-07"]
    assert all("records" in m and "dropped" in m and "s)" in m for m in day_lines)


def test_empty_archive_is_an_error(tmp_path):
    with pytest.raises(FileNotFoundError):
        write_dataset(tmp_path / "raw", tmp_path / "derived", timer=FakeTimer())
    assert build_dataset.main(["--raw", str(tmp_path / "raw"), "--out", str(tmp_path / "d")]) == 1
