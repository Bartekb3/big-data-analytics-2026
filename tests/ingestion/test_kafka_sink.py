"""The producers write their events to a real Kafka broker, and they can be read back as the contract says.

Marker `kafka`: needs `KAFKA_BOOTSTRAP` (the compose broker); skipped without it. Commands:
architecture/RUNNING.md#running-tests. Each run uses its own temporary topics with 3 partitions and deletes them.
"""

import json
import os
import uuid

import pytest

from gametrend.common.kafka_contract import is_valid
from gametrend.ingestion import config, runner
from gametrend.ingestion.runner import Producers
from gametrend.ingestion.sink import KafkaSink

from .conftest import FakeClient, FakeClock, load, ok

pytestmark = pytest.mark.kafka

PARTITIONS = 3
TIMEOUT_S = 30


@pytest.fixture
def kafka():
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP")
    if not bootstrap:
        pytest.skip("KAFKA_BOOTSTRAP is not set (architecture/RUNNING.md#running-tests)")
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap})
    suffix = uuid.uuid4().hex[:12]
    topics = {"roblox": f"test.roblox.{suffix}", "steam": f"test.steam.{suffix}"}
    for f in admin.create_topics([NewTopic(t, PARTITIONS, 1) for t in topics.values()]).values():
        f.result(TIMEOUT_S)
    try:
        yield bootstrap, topics
    finally:
        for f in admin.delete_topics(list(topics.values())).values():
            f.result(TIMEOUT_S)


def read_all(bootstrap: str, topic: str, expected: int) -> list:
    from confluent_kafka import Consumer

    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": f"test-{uuid.uuid4().hex}",
                         "auto.offset.reset": "earliest", "enable.auto.commit": False})
    consumer.subscribe([topic])
    records, empty_polls = [], 0
    try:
        while len(records) < expected and empty_polls < TIMEOUT_S:
            msg = consumer.poll(1.0)
            if msg is None:
                empty_polls += 1
            elif msg.error() is None:
                records.append(msg)
    finally:
        consumer.close()
    return records


def test_producer_events_land_in_kafka_keyed_by_game_and_valid(kafka, monkeypatch):
    bootstrap, topics = kafka
    monkeypatch.setattr(runner, "TOPIC", topics)  # the real topics stay untouched
    clock = FakeClock()
    client = FakeClient(clock)
    client.script("roblox_games", ok(load("roblox_games")))
    client.script("roblox_votes", ok(load("roblox_votes")))
    client.script("steam_players", ok(load("steam_current_players")["730"]))  # recorded per appid
    sink = KafkaSink(bootstrap)
    p = Producers(config.Settings(mode="real", countries=("us",)), client, sink, clock)

    roblox_ids = [it["id"] for it in load("roblox_games")["data"]]
    p.poll_batch("roblox_games", roblox_ids)
    p.poll_batch("roblox_votes", roblox_ids)
    p.poll_batch("steam_players", [730])
    assert sink.flush(TIMEOUT_S) == 0
    counts = p.stats.take()
    sent = {"roblox": counts["roblox_games"]["sent"] + counts["roblox_votes"]["sent"],
            "steam": counts["steam_players"]["sent"]}
    assert sent["roblox"] > 0 and sent["steam"] > 0
    assert all(c["failed"] == 0 for c in counts.values())  # every delivery callback reported success

    for platform, topic in topics.items():
        records = read_all(bootstrap, topic, sent[platform])
        assert len(records) == sent[platform]
        partition_of_key = {}
        for msg in records:
            event = json.loads(msg.value().decode("utf-8"))
            assert is_valid(platform, event)
            assert msg.key() == str(event["id"]).encode()
            # one game always on one partition (murmur2_random, as the Java tools)
            assert partition_of_key.setdefault(msg.key(), msg.partition()) == msg.partition()
        kinds = {json.loads(m.value())["kind"] for m in records}
        assert kinds == ({"game", "meta", "votes"} if platform == "roblox" else {"players"})
