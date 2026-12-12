import pytest

from gametrend.matching import config
from gametrend.matching.cli import main
from gametrend.matching.config import settings_from_env


def test_defaults_live_in_the_code_not_only_in_env():
    s = settings_from_env({"MONGO_URI": "mongodb://x"})
    assert s.threshold == config.DEFAULT_THRESHOLD == 0.8
    assert s.search_url == "http://127.0.0.1:8080/search-api/omni-search"


def test_environment_and_command_line_values():
    env = {"MONGO_URI": "mongodb://x", "MATCHING_THRESHOLD": "0.7", "MATCHING_API_URL": "https://apis.roblox.com/"}
    s = settings_from_env(env)
    assert s.threshold == 0.7 and s.search_url == "https://apis.roblox.com/search-api/omni-search"
    s = settings_from_env(env, api_url="http://mockapi:8080", threshold=0.9)
    assert s.threshold == 0.9 and s.api_url == "http://mockapi:8080"
    assert settings_from_env({**env, "MATCHING_THRESHOLD": ""}).threshold == 0.8


def test_missing_mongo_uri_and_bad_threshold():
    with pytest.raises(ValueError, match="MONGO_URI"):
        settings_from_env({})
    with pytest.raises(ValueError, match="threshold"):
        settings_from_env({"MONGO_URI": "mongodb://x"}, threshold=1.5)


def test_export_refuses_existing_files_before_any_search(tmp_path, monkeypatch):
    monkeypatch.setenv("MONGO_URI", "mongodb://127.0.0.1:1")
    (tmp_path / "sample.csv").write_text("labels", encoding="utf-8")
    assert main(["export", "--out", str(tmp_path)]) == 1
    assert (tmp_path / "sample.csv").read_text(encoding="utf-8") == "labels"
