"""Integration tests for Broker, ConsumerOffsetStore, and FastAPI HTTP API."""

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from minikafka.api import create_app
from minikafka.broker import Broker
from minikafka.broker import UnexpectedFollowerError


def test_produce_consume_and_key_routing(tmp_path: Path) -> None:
    broker = Broker(broker_id="b1", data_dir=tmp_path / "b1")
    client = TestClient(create_app(broker))
    try:
        res = client.post("/topics", json={"topic": "orders", "num_partitions": 3})
        assert res.status_code == 201
        assert res.json()["num_partitions"] == 3

        # Same key always lands on the same partition
        partitions_for_u42 = []
        for i in range(4):
            r = client.post(
                "/topics/orders/produce",
                json={"key": "user_42", "value": f"order-{i}"},
            )
            assert r.status_code == 201
            partitions_for_u42.append(r.json()["partition"])
        assert len(set(partitions_for_u42)) == 1
        pid = partitions_for_u42[0]

        # Consume from offset 0 and from offset 2
        c1 = client.get(f"/topics/orders/partitions/{pid}/consume?offset=0&max_records=10")
        assert c1.status_code == 200
        assert [rec["value"] for rec in c1.json()["records"]] == [
            "order-0",
            "order-1",
            "order-2",
            "order-3",
        ]

        c2 = client.get(f"/topics/orders/partitions/{pid}/consume?offset=2&max_records=1")
        assert [rec["offset"] for rec in c2.json()["records"]] == [2]
        assert c2.json()["records"][0]["value"] == "order-2"
    finally:
        broker.close()


def test_independent_consumer_groups_and_durable_offset_commit(tmp_path: Path) -> None:
    data_dir = tmp_path / "b1"
    broker1 = Broker(broker_id="b1", data_dir=data_dir)
    client1 = TestClient(create_app(broker1))
    client1.post("/topics", json={"topic": "events", "num_partitions": 2})
    client1.post("/topics/events/partitions/0/produce", json={"value": "e0"})
    client1.post("/topics/events/partitions/0/produce", json={"value": "e1"})

    # Group "email" commits offset 2; Group "analytics" commits offset 1
    r1 = client1.post(
        "/consumers/email/offsets",
        json={"topic": "events", "partition_id": 0, "offset": 2},
    )
    r2 = client1.post(
        "/consumers/analytics/offsets",
        json={"topic": "events", "partition_id": 0, "offset": 1},
    )
    assert r1.status_code == 200
    assert r2.status_code == 200
    broker1.close()

    # Restart broker from same data_dir and verify both logs and offsets survive
    broker2 = Broker(broker_id="b1", data_dir=data_dir)
    client2 = TestClient(create_app(broker2))
    try:
        g_email = client2.get("/consumers/email/offsets?topic=events&partition_id=0")
        g_analytics = client2.get("/consumers/analytics/offsets?topic=events&partition_id=0")
        assert g_email.json()["committed_offset"] == 2
        assert g_analytics.json()["committed_offset"] == 1

        # Partition assignment across 2 consumers in a group
        assign = client2.get("/consumers/email/assignment?topic=events&members=c1,c2")
        assert assign.status_code == 200
        assert assign.json()["assignments"] == {"c1": [0], "c2": [1]}
    finally:
        broker2.close()


def test_idempotent_producer_deduplicates_retries(tmp_path: Path) -> None:
    broker = Broker(broker_id="b1", data_dir=tmp_path / "b1")
    client = TestClient(create_app(broker))
    try:
        client.post("/topics", json={"topic": "payments", "num_partitions": 1})

        first = client.post(
            "/topics/payments/partitions/0/produce",
            json={"value": "charge-100", "producer_id": "prod-A", "seq": 0},
        )
        retry = client.post(
            "/topics/payments/partitions/0/produce",
            json={"value": "charge-100", "producer_id": "prod-A", "seq": 0},
        )
        assert first.status_code == 201
        assert retry.status_code == 201
        assert first.json()["offset"] == 0
        assert retry.json()["offset"] == 0
        assert retry.json()["deduplicated"] is True

        # Only 1 record exists in the log
        consumed = client.get("/topics/payments/partitions/0/consume?offset=0&max_records=10")
        assert len(consumed.json()["records"]) == 1
    finally:
        broker.close()


def test_follower_rejects_direct_writes_with_503(tmp_path: Path) -> None:
    broker = Broker(broker_id="b2", data_dir=tmp_path / "b2")
    client = TestClient(create_app(broker))
    try:
        client.post(
            "/topics",
            json={
                "topic": "orders",
                "num_partitions": 1,
                "role": "follower",
                "leader_url": "http://127.0.0.1:8001",
            },
        )
        res = client.post("/topics/orders/partitions/0/produce", json={"value": "bad-write"})
        assert res.status_code == 503
    finally:
        broker.close()


def test_leader_rejects_unconfigured_follower_progress(tmp_path: Path) -> None:
    broker = Broker(broker_id="b1", data_dir=tmp_path / "b1")
    try:
        broker.create_topic("orders", expected_followers={"b2"})
        with pytest.raises(UnexpectedFollowerError):
            broker.record_follower_fetch("orders", 0, "unknown-broker", 1)
    finally:
        broker.close()


def test_replica_role_and_epoch_survive_broker_restart(tmp_path: Path) -> None:
    data_dir = tmp_path / "b2"
    broker = Broker(broker_id="b2", data_dir=data_dir)
    broker.create_topic(
        "orders",
        role="follower",
        leader_url="http://leader:8001",
    )
    broker.close()

    restarted = Broker(broker_id="b2", data_dir=data_dir)
    try:
        state = restarted.get_partition("orders", 0)
        assert state.role == "follower"
        assert state.leader_url == "http://leader:8001"

        restarted.promote_to_leader("orders", 0, expected_followers=set())
        restarted.close()

        after_promotion = Broker(broker_id="b2", data_dir=data_dir)
        try:
            promoted = after_promotion.get_partition("orders", 0)
            assert promoted.role == "leader"
            assert promoted.leader_epoch == 2
        finally:
            after_promotion.close()
    finally:
        restarted.close()
