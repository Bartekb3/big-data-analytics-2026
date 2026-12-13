from datetime import timedelta, timezone

import pytest
from bson.json_util import CANONICAL_JSON_OPTIONS, loads

from gametrend.ml.bootstrap import BootstrapError, data_problems, manifest_problems, output_document, run
from gametrend.ml.sources import games_index
from gametrend.ml.training import TrainingData

from .training_helpers import E, FIRST_HOUR, LAST_HOUR, TRAIN_DAYS, dataset, numpy_fit, utc, write_files

H = timedelta(hours=1)
READ = CANONICAL_JSON_OPTIONS.with_options(tz_aware=True, tzinfo=timezone.utc)


def _manifest(first, last):
    return {"archive": {"first_hour": first.isoformat(), "last_hour": last.isoformat()}}


def test_manifest_must_cover_the_first_training_day_up_to_e_plus_3h():
    assert manifest_problems(_manifest(utc(5, 19), utc(11, 2)), TRAIN_DAYS, E) == []
    assert len(manifest_problems(_manifest(utc(6, 1), utc(11, 2)), TRAIN_DAYS, E)) == 1   # starts too late
    assert len(manifest_problems(_manifest(utc(5, 19), utc(11, 1)), TRAIN_DAYS, E)) == 1  # 11 Nov 02:00 missing
    assert manifest_problems({}, TRAIN_DAYS, E)[0].startswith("manifest without")


def _data(skip=frozenset(), last=LAST_HOUR):
    hourly, buckets, games = dataset(skip_hours=skip, last_hour=last)
    return TrainingData(hourly, buckets, games_index(games))


def test_a_day_with_a_two_hour_gap_is_complete():
    assert data_problems(_data(skip={utc(9, 4), utc(9, 5)}), TRAIN_DAYS, E) == []


def test_a_mostly_missing_training_day_is_an_error():
    problems = data_problems(_data(skip={utc(7, h) for h in range(12)}), TRAIN_DAYS, E)
    assert len(problems) == 2  # both platforms
    assert "2026-11-07 has 12 hours" in problems[0]


def test_missing_hours_after_e_are_an_error():
    problems = data_problems(_data(last=utc(11, 1)), TRAIN_DAYS, E)
    assert len(problems) == 2 and "2026-11-11T02:00" in problems[0]


def test_run_writes_canonical_extended_json(tmp_path):
    hourly, buckets, games = dataset()
    write_files(tmp_path / "derived", hourly, buckets, games)
    out = tmp_path / "models" / "bootstrap.json"
    result = run(tmp_path / "derived", out, numpy_fit, TRAIN_DAYS, E)
    text = out.read_text(encoding="utf-8")
    assert '"$date"' in text and '"$numberInt"' in text and '"$numberDouble"' in text
    assert loads(text, json_options=READ) == output_document(result)
    doc = loads(text, json_options=READ)
    assert len(doc["model_coeffs"]) == 3 and len(doc["model_health"]) == 2
    assert {d["source"] for d in doc["model_coeffs"] + doc["model_health"]} == {"bootstrap"}
    assert isinstance(doc["model_health"][0]["n"], int) and isinstance(doc["model_health"][0]["mae_now"], float)
    assert isinstance(doc["model_health"][0]["rmse_model"], float)


def test_missing_manifest_is_an_error_and_writes_nothing(tmp_path):
    hourly, buckets, games = dataset()
    write_files(tmp_path / "derived", hourly, buckets, games, manifest=False)
    out = tmp_path / "bootstrap.json"
    with pytest.raises(BootstrapError, match="manifest.json not found"):
        run(tmp_path / "derived", out, numpy_fit, TRAIN_DAYS, E)
    assert not out.exists()


def test_incomplete_data_is_an_error_and_keeps_the_old_file(tmp_path):
    hourly, buckets, games = dataset(skip_hours={utc(8, h) for h in range(10)})
    write_files(tmp_path / "derived", hourly, buckets, games, first_hour=FIRST_HOUR)
    out = tmp_path / "bootstrap.json"
    out.write_text("old", encoding="utf-8")
    with pytest.raises(BootstrapError, match="2026-11-08 has 14 hours"):
        run(tmp_path / "derived", out, numpy_fit, TRAIN_DAYS, E)
    assert out.read_text(encoding="utf-8") == "old"


def test_a_pair_that_cannot_be_fitted_is_an_error(tmp_path):
    hourly, buckets, games = dataset()
    steam_ids = {r["id"] for r in hourly if r["platform"] == "steam"}
    hourly = [r for r in hourly if r["platform"] == "roblox" or r["id"] == min(steam_ids)]  # 1 Steam game: 91 rows
    write_files(tmp_path / "derived", hourly, buckets, games)
    with pytest.raises(BootstrapError, match="projection_3h/steam: 91 training rows"):
        run(tmp_path / "derived", tmp_path / "bootstrap.json", numpy_fit, TRAIN_DAYS, E)


def test_a_model_that_does_not_fit_the_feature_functions_is_an_error_and_writes_nothing(tmp_path, monkeypatch):
    import gametrend.ml.bootstrap as bootstrap

    real = bootstrap.train_run

    def broken_run(*args, **kwargs):
        result = real(*args, **kwargs)
        del result.results[1].coeffs["coeffs"]["level"]  # projection_3h/roblox without its level coefficient
        return result

    monkeypatch.setattr(bootstrap, "train_run", broken_run)
    hourly, buckets, games = dataset()
    write_files(tmp_path / "derived", hourly, buckets, games)
    out = tmp_path / "bootstrap.json"
    with pytest.raises(BootstrapError, match=r"projection_3h/roblox: .*missing \['level'\]"):
        run(tmp_path / "derived", out, numpy_fit, TRAIN_DAYS, E)
    assert not out.exists()
