import re

import pytest
import requests

from gametrend.matching.search import Hit, HttpSearcher, SearchError, parse_hits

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
