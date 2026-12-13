import re

import pytest
import requests

from gametrend.matching.search import (ArchiveSearcher, Hit, HttpSearcher, SearchError, latest_answers, parse_hits,
                                       read_search_records)

from .helpers import load


def test_parse_recorded_answer():
    hits = parse_hits(load("roblox_search_response.json"))
    assert len(hits) == 40
    first = hits[0]
    assert (first.roblox_id, first.name, first.url_path) == (7436755782, "[🎃] Grow a Garden 🌶️",
                                                             "/games/126884695634066/Grow-a-Garden")
    assert isinstance(first.players, int) and first.players >= 0
    assert len({h.roblox_id for h in hits}) == 40


def test_parse_skips_other_groups_duplicates_and_items_without_id_or_name():
    body = {"searchResults": [
        {"contentGroupType": "Game", "contents": [{"universeId": 1, "name": "A"}, {"universeId": 1, "name": "A"}]},
        {"contentGroupType": "Experience", "contents": [{"universeId": 2, "name": "B"}]},
        {"contentGroupType": "Game", "contents": [{"universeId": None, "name": "C"}, {"universeId": 3, "name": ""},
                                                  {"universeId": 4, "name": "D", "canonicalUrlPath": ""}]},
    ]}
    assert parse_hits(body) == [Hit(1, "A"), Hit(4, "D")]


def test_parse_player_count_missing_or_invalid_is_none_and_zero_is_kept():
    body = {"searchResults": [{"contentGroupType": "Game", "contents": [
        {"universeId": 1, "name": "A", "playerCount": 0}, {"universeId": 2, "name": "B", "playerCount": 57},
        {"universeId": 3, "name": "C"}, {"universeId": 4, "name": "D", "playerCount": "12"},
        {"universeId": 5, "name": "E", "playerCount": True}, {"universeId": 6, "name": "F", "playerCount": -1}]}]}
    assert [h.players for h in parse_hits(body)] == [0, 57, None, None, None, None]


def test_empty_answer_of_the_mock_has_no_hits():
    assert parse_hits({"searchResults": []}) == []


@pytest.mark.parametrize("body", [None, [], {}, {"searchResults": None}])
def test_answer_without_results_list_is_an_error(body):
    with pytest.raises(SearchError):
        parse_hits(body)


class Answer:
    def __init__(self, status, body=None, headers=None, not_json=False):
        self.status_code, self._body, self.headers, self._not_json = status, body, headers or {}, not_json

    def json(self):
        if self._not_json:
            raise ValueError("not JSON")
        return self._body


class FakeSession:
    def __init__(self, answer):
        self.answer = answer
        self.calls = []

    def get(self, url, params, timeout):
        self.calls.append((url, params))
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer


class FakeTime:
    def __init__(self):
        self.now = 100.0
        self.slept = []

    def monotonic(self):
        return self.now

    def sleep(self, s):
        self.slept.append(s)
        self.now += s


def _searcher(answer, pace=1.0):
    t = FakeTime()
    return HttpSearcher("http://mock/search-api/omni-search", FakeSession(answer), pace, t.sleep, t.monotonic), t


def test_search_sends_the_title_unchanged():
    s, _ = _searcher(Answer(200, load("roblox_search_response.json")))
    assert len(s.search("Grow a Garden™ 2")) == 40
    assert s.session.calls == [("http://mock/search-api/omni-search",
                                {"searchQuery": "Grow a Garden™ 2", "pageType": "all"})]


def test_requests_are_paced():
    s, t = _searcher(Answer(200, {"searchResults": []}), pace=1.0)
    s.search("a")
    t.now += 0.25
    s.search("b")
    assert t.slept == [0.75]


@pytest.mark.parametrize("answer, text", [
    (Answer(503, {}, {"X-Mock-Reason": "end"}), "HTTP 503 (end)"),
    (Answer(429, {}), "HTTP 429"),
    (Answer(200, not_json=True), "not JSON"),
    (Answer(200, {"x": 1}), "searchResults"),
    (requests.ConnectionError("refused"), "ConnectionError"),
])
def test_every_failure_raises(answer, text):
    s, _ = _searcher(answer)
    with pytest.raises(SearchError, match=re.escape(text)):
        s.search("q")


# ---------------------------------------------------------------- archive searcher

def record(query, at, body, status=200, feed="roblox_search"):
    return {"feed": feed, "requested_at": at, "status": status, "body": body,
            "url": f"https://apis.roblox.com/search-api/omni-search?searchQuery={query}&pageType=all"}


def test_latest_answers_keep_the_latest_successful_answer_per_query():
    old, new = {"searchResults": [], "v": 1}, {"searchResults": [], "v": 2}
    recs = [record("Rat+Game", "2026-11-09T09:00:00Z", old), record("Rat+Game", "2026-11-10T09:03:00Z", new),
            record("Rat+Game", "2026-11-10T10:00:00Z", {"error": 1}, status=429),     # failed: skipped
            record("Other", "2026-11-10T09:04:00Z", old, feed="roblox_games"),         # other feed
            {"feed": "roblox_search", "status": 200, "body": old, "url": "https://x/omni-search"}]  # no query
    assert latest_answers(recs) == {"Rat Game": new}


def test_archive_searcher_parses_known_queries_and_answers_unknown_ones_empty():
    searcher = ArchiveSearcher({"Grow a Garden": load("roblox_search_response.json")})
    assert len(searcher.search("Grow a Garden")) == 40
    assert searcher.search("never searched") == []


def test_read_search_records_reads_the_feed_files_and_skips_bad_lines(tmp_path):
    import gzip
    import json
    part = tmp_path / "roblox_search" / "date=2026-11-10"
    part.mkdir(parents=True)
    with gzip.open(part / "09.jsonl.gz", "wt", encoding="utf-8") as fh:
        fh.write(json.dumps(record("A", "2026-11-10T09:00:00Z", {"searchResults": []})) + "\n{broken\n")
    assert [r["requested_at"] for r in read_search_records(tmp_path)] == ["2026-11-10T09:00:00Z"]
    assert ArchiveSearcher.from_raw(tmp_path).answers == {"A": {"searchResults": []}}
