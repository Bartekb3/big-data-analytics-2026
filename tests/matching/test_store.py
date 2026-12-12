"""MatchStore and its pure helpers against in-memory fakes of the pymongo calls it uses (no MongoDB)."""

from datetime import timedelta

from bson.int64 import Int64
from pymongo import DeleteOne, ReplaceOne

from gametrend.matching.scoring import Pair
from gametrend.matching.search import Hit
from gametrend.matching.store import BV_MATCHES, GAME_METRICS, MatchStore, match_document, rebuild_ops

from .helpers import GARDEN, day

NOW = day(2026, 11, 11) + timedelta(hours=17)


def _pair(roblox_id, desc=0.5, players=None):
    return Pair(steam=GARDEN, hit=Hit(roblox_id, "x", players=players), tracked=desc is not None, title_score=0.9,
                confidence=0.7 if desc is not None else 0.9, desc_score=desc)


def test_match_document_types_and_absent_desc_score():
    doc = match_document(_pair(5), NOW)
    assert doc == {"steam_id": Int64(111), "roblox_id": Int64(5), "confidence": 0.7, "title_score": 0.9,
                   "desc_score": 0.5, "matched_at": NOW, "roblox_name": "x"}
    assert isinstance(doc["steam_id"], Int64) and isinstance(doc["roblox_id"], Int64)
    assert "desc_score" not in match_document(_pair(6, desc=None), NOW)


def test_match_document_search_players_kept_including_zero_and_absent_when_missing():
    assert match_document(_pair(5, players=0), NOW)["search_players"] == 0
    assert match_document(_pair(5, players=1234), NOW)["search_players"] == 1234
    assert "search_players" not in match_document(_pair(5), NOW)


def test_rebuild_upserts_produced_pairs_and_deletes_the_others():
    docs = [match_document(_pair(5), NOW), match_document(_pair(6), NOW)]
    ops = rebuild_ops({(111, 5), (111, 9), (222, 6)}, docs)
    assert [type(o) for o in ops] == [ReplaceOne, ReplaceOne, DeleteOne, DeleteOne]
    assert ops[0]._filter == {"steam_id": Int64(111), "roblox_id": Int64(5)} and ops[0]._upsert
    assert [o._filter for o in ops[2:]] == [{"steam_id": Int64(111), "roblox_id": Int64(9)},
                                            {"steam_id": Int64(222), "roblox_id": Int64(6)}]


def test_rebuild_with_no_pairs_deletes_everything_and_nothing_to_do_is_empty():
    assert [type(o) for o in rebuild_ops({(1, 2)}, [])] == [DeleteOne]
    assert rebuild_ops(set(), []) == []


class FakeCollection:
    def __init__(self, docs=()):
        self.docs = list(docs)
        self.bulk = []

    def _match(self, d, flt):
        for k, cond in flt.items():
            if isinstance(cond, dict):
                if "$gte" in cond and not d.get(k) >= cond["$gte"]:
                    return False
            elif d.get(k) != cond:
                return False
        return True

    def find_one(self, flt, projection=None, sort=None):
        found = sorted((d for d in self.docs if self._match(d, flt)), key=lambda d: d[sort[0][0]], reverse=True)
        return found[0] if found else None

    def find(self, flt, projection=None, session=None):
        return [d for d in self.docs if self._match(d, flt)]

    def bulk_write(self, ops, ordered, session):
        assert session is not None
        self.bulk.append(ops)


class FakeSession:
    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def with_transaction(self, fn):
        fn(self)


class FakeClient:
    def start_session(self):
        return FakeSession()


def test_latest_observed_reads_the_latest_buckets_of_both_platforms():
    ts = NOW.replace(minute=0)
    db = {GAME_METRICS: FakeCollection([
        {"platform": "roblox", "ts": ts, "observed_at": ts + timedelta(minutes=2)},
        {"platform": "roblox", "ts": ts + timedelta(minutes=5)},  # votes first: no observed_at
        {"platform": "roblox", "ts": ts - timedelta(hours=1), "observed_at": ts - timedelta(hours=1)},
        {"platform": "steam", "ts": ts, "observed_at": ts + timedelta(minutes=4)},
    ])}
    values = MatchStore(FakeClient(), db).latest_observed()
    assert sorted(v for v in values if v) == [ts + timedelta(minutes=2), ts + timedelta(minutes=4)]


def test_latest_observed_without_data():
    assert MatchStore(FakeClient(), {GAME_METRICS: FakeCollection()}).latest_observed() == []


def test_replace_matches_in_one_transaction():
    coll = FakeCollection([{"steam_id": Int64(111), "roblox_id": Int64(9)}])
    deleted = MatchStore(FakeClient(), {BV_MATCHES: coll}).replace_matches([match_document(_pair(5), NOW)])
    assert deleted == 1
    (ops,) = coll.bulk
    assert [type(o) for o in ops] == [ReplaceOne, DeleteOne]
