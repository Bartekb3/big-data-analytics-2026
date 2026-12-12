"""MongoDB I/O of matching: data time, Steam and Roblox games, the bv_matches rebuild. Thin layer.

Collections: architecture/contracts/mongodb-collections.md (games, game_metrics, bv_matches).
"""

from datetime import datetime, timedelta

from bson.int64 import Int64
from pymongo import DESCENDING, DeleteOne, ReplaceOne

from .scoring import Pair

GAME_METRICS = "game_metrics"
GAMES = "games"
BV_MATCHES = "bv_matches"
PLATFORMS = ("roblox", "steam")
# Buckets read behind the latest one per platform when looking for the latest observed_at: the latest
# bucket can hold only documents without player data (votes first), which have no observed_at
LATEST_LOOKBACK = timedelta(minutes=10)
ID_CHUNK = 1000


def match_document(pair: Pair, matched_at: datetime) -> dict:
    """bv_matches document of a pair; desc_score absent when a description was empty, search_players absent
    when the search result had no player count (missing is not zero)."""
    doc = {"steam_id": Int64(pair.steam.id), "roblox_id": Int64(pair.hit.roblox_id),
           "confidence": pair.confidence, "title_score": pair.title_score, "matched_at": matched_at,
           "roblox_name": pair.hit.name}
    if pair.desc_score is not None:
        doc["desc_score"] = pair.desc_score
    if pair.hit.players is not None:
        doc["search_players"] = pair.hit.players
    return doc


def rebuild_ops(existing: set[tuple[int, int]], docs: list[dict]) -> list:
    """Upsert every produced pair (whole document: matching owns all fields), delete the pairs not produced."""
    produced = {(int(d["steam_id"]), int(d["roblox_id"])) for d in docs}
    ops = [ReplaceOne({"steam_id": d["steam_id"], "roblox_id": d["roblox_id"]}, d, upsert=True) for d in docs]
    ops += [DeleteOne({"steam_id": Int64(s), "roblox_id": Int64(r)}) for s, r in sorted(existing - produced)]
    return ops


class MatchStore:
    def __init__(self, client, db):
        self.client = client
        self.db = db

    def latest_observed(self) -> list[datetime | None]:
        """observed_at of the documents in the latest buckets of game_metrics, per platform."""
        values = []
        for platform in PLATFORMS:
            latest = self.db[GAME_METRICS].find_one({"platform": platform}, {"ts": 1}, sort=[("ts", DESCENDING)])
            if latest is None:
                continue
            flt = {"platform": platform, "ts": {"$gte": latest["ts"] - LATEST_LOOKBACK}}
            values += [d.get("observed_at") for d in self.db[GAME_METRICS].find(flt, {"observed_at": 1})]
        return values

    def steam_games(self) -> list[dict]:
        return list(self.db[GAMES].find({"platform": "steam"}, {"id": 1, "name": 1, "description": 1, "released": 1}))

    def roblox_games(self, ids: list[int]) -> list[dict]:
        docs, ids = [], sorted(set(ids))
        for i in range(0, len(ids), ID_CHUNK):
            chunk = [Int64(x) for x in ids[i:i + ID_CHUNK]]
            docs += self.db[GAMES].find({"platform": "roblox", "id": {"$in": chunk}},
                                        {"id": 1, "description": 1, "created": 1})
        return docs

    def replace_matches(self, docs: list[dict]) -> int:
        """Rebuild bv_matches in one transaction (readers never see half a rebuild); returns pairs deleted."""
        deleted = 0

        def txn(session):
            nonlocal deleted
            coll = self.db[BV_MATCHES]
            existing = {(int(d["steam_id"]), int(d["roblox_id"]))
                        for d in coll.find({}, {"steam_id": 1, "roblox_id": 1}, session=session)}
            ops = rebuild_ops(existing, docs)
            deleted = sum(isinstance(op, DeleteOne) for op in ops)
            if ops:
                coll.bulk_write(ops, ordered=False, session=session)

        with self.client.start_session() as session:
            session.with_transaction(txn)
        return deleted
