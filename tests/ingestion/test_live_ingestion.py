"""The producers in real mode against the real Roblox and Steam APIs: every feed gives events that pass the
contract check, with the request time as `ts`.

Never run by default (needs the network). Run manually: uv run pytest -m live tests/ingestion
"""

from datetime import datetime, timedelta, timezone

import pytest

from gametrend.common.kafka_contract import TOPIC, is_valid, parse_utc
from gametrend.ingestion import config
from gametrend.ingestion.clock import SystemClock
from gametrend.ingestion.http import HttpClient
from gametrend.ingestion.runner import Producers

from .conftest import FakeSink

pytestmark = pytest.mark.live

STEAM_IDS = [730, 570]  # Counter-Strike 2, Dota 2: always have players and store details


def test_real_mode_produces_valid_events_from_every_feed():
    settings = config.Settings(mode="real", countries=("us",))
    clock = SystemClock()
    sink = FakeSink()
    p = Producers(settings, HttpClient(settings, clock), sink, clock)
    started = clock.now()

    p.sorts_cycle("us")  # also gives the Roblox IDs to poll, as discovery does
    roblox_ids = list(dict.fromkeys(e["id"] for _, e in sink.sent if e["kind"] == "sort"))[:50]
    assert roblox_ids
    p.poll_batch("roblox_games", roblox_ids)
    p.poll_batch("roblox_votes", roblox_ids)
    for appid in STEAM_IDS:
        p.poll_batch("steam_players", [appid])
    p.details_pending |= set(STEAM_IDS)
    p.fetch_details()

    by_kind = {}
    for topic, event in sink.sent:
        platform = {v: k for k, v in TOPIC.items()}[topic]
        assert is_valid(platform, event), event
        assert started - timedelta(seconds=1) <= parse_utc(event["ts"]) <= datetime.now(timezone.utc)
        by_kind.setdefault((platform, event["kind"]), set()).add(event["id"])
    assert set(by_kind) == {("roblox", "sort"), ("roblox", "game"), ("roblox", "meta"), ("roblox", "votes"),
                            ("steam", "players"), ("steam", "meta")}
    assert by_kind[("steam", "players")] == set(STEAM_IDS)
    assert by_kind[("steam", "meta")] == set(STEAM_IDS)
    counts = p.stats.take()
    assert all(c["errors"] == 0 and c["failed"] == 0 for c in counts.values()), counts
    print({k: len(v) for k, v in by_kind.items()}, counts)
