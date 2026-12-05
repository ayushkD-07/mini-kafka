"""Integration tests for Leader-Follower replication, High Watermark, ISR, acks=all, and failover."""

import time
from pathlib import Path

from fastapi.testclient import TestClient

from minikafka.api import create_app
from minikafka.broker import Broker
from minikafka.replication import ReplicationWorker


def _make_cluster(tmp_path: Path, isr_lag_timeout_ms: int = 5000, min_isr: int = 2):
    leader = Broker(broker_id="b1", data_dir=tmp_path / "b1")
    follower = Broker(broker_id="b2", data_dir=tmp_path / "b2")
    leader_app = create_app(leader)
    follower_app = create_app(follower)

    leader.create_topic(
        topic="orders",
        num_partitions=1,
        role="leader",
        expected_followers={"b2"},
        min_insync_replicas=min_isr,
        isr_lag_timeout_ms=isr_lag_timeout_ms,
    )
    follower.create_topic(
        topic="orders",
        num_partitions=1,
        role="follower",
        leader_url="http://leader",
    )

    worker = ReplicationWorker(
        follower,
        poll_interval_s=0.02,
        client_factory=lambda _url: TestClient(leader_app),
    )
    return leader, follower, leader_app, follower_app, worker


def test_high_watermark_gates_consumer_reads_until_replicated(tmp_path: Path) -> None:
    leader, follower, leader_app, _, worker = _make_cluster(tmp_path)
    leader_client = TestClient(leader_app)
    try:
        # Append with acks=1: on leader disk, but follower has NOT replicated yet -> HW == 0
        res = leader_client.post(
            "/topics/orders/partitions/0/produce",
            json={"value": "msg-0", "acks": "1"},
        )
        assert res.status_code == 201
        assert res.json()["offset"] == 0

        # Consumers cannot read uncommitted offset 0 before HW advances
        c_before = leader_client.get("/topics/orders/partitions/0/consume?offset=0")
        assert c_before.json()["high_watermark"] == 0
        assert c_before.json()["records"] == []

        # Sync #1 pulls record 0; Sync #2 reports follower offset=1 so Leader advances HW=1
        worker.sync_once()
        worker.sync_once()

        c_after = leader_client.get("/topics/orders/partitions/0/consume?offset=0")
        assert c_after.json()["high_watermark"] == 1
        assert [r["value"] for r in c_after.json()["records"]] == ["msg-0"]
        assert follower.get_partition("orders", 0).log.next_offset == 1
    finally:
        worker.stop()
        leader.close()
        follower.close()


def test_acks_all_waits_for_isr_and_rejects_when_isr_shrinks(tmp_path: Path) -> None:
    leader, follower, leader_app, _, worker = _make_cluster(
        tmp_path, isr_lag_timeout_ms=250, min_isr=2
    )
    leader_client = TestClient(leader_app)
    worker.start()
    try:
        # With background worker running, acks=all succeeds once follower replicates
        r_ok = leader_client.post(
            "/topics/orders/partitions/0/produce",
            json={"value": "durable-msg", "acks": "all"},
        )
        assert r_ok.status_code == 201
        assert r_ok.json()["offset"] == 0

        # Stop follower -> after isr_lag_timeout_ms, ISR shrinks from {b1, b2} to {b1}
        worker.stop()
        time.sleep(0.32)

        meta = leader_client.get("/topics/orders/metadata").json()
        assert meta["partitions"][0]["isr"] == ["b1"]

        # acks=all now fails with 503 because ISR (1) < min_insync_replicas (2)
        r_fail = leader_client.post(
            "/topics/orders/partitions/0/produce",
            json={"value": "blocked-msg", "acks": "all"},
        )
        assert r_fail.status_code == 503
    finally:
        worker.stop()
        leader.close()
        follower.close()


def test_failover_and_divergent_tail_truncation(tmp_path: Path) -> None:
    leader, follower, leader_app, follower_app, worker = _make_cluster(tmp_path)
    leader_client = TestClient(leader_app)
    follower_client = TestClient(follower_app)
    try:
        # Replicate offset 0 cleanly
        leader_client.post("/topics/orders/partitions/0/produce", json={"value": "committed-0"})
        worker.sync_once()
        worker.sync_once()

        # Simulate stale follower having an extra uncommitted record at offset 1
        # while the promoted new leader only has offset 0.
        follower.get_partition("orders", 0).log.append(key=b"", value=b"stale-uncommitted")
        assert follower.get_partition("orders", 0).log.next_offset == 2

        # Follower syncs against leader (whose LEO=1) -> truncates stale offset 1!
        worker.sync_once()
        assert follower.get_partition("orders", 0).log.next_offset == 1

        # Promote follower to Leader (epoch advances from 1 -> 2)
        p_res = follower_client.post(
            "/internal/promote/orders/0",
            json={"expected_followers": []},
        )
        assert p_res.status_code == 200
        assert p_res.json()["partitions"][0]["role"] == "leader"
        assert p_res.json()["partitions"][0]["leader_epoch"] == 2

        # New leader accepts writes at offset 1
        w_res = follower_client.post(
            "/topics/orders/partitions/0/produce",
            json={"value": "after-failover-1"},
        )
        assert w_res.status_code == 201
        assert w_res.json()["offset"] == 1
    finally:
        worker.stop()
        leader.close()
        follower.close()


def test_replication_preserves_arbitrary_binary_payloads(tmp_path: Path) -> None:
    leader, follower, _, _, worker = _make_cluster(tmp_path)
    try:
        expected_key = b"user\xff"
        expected_value = b"event\x00\xfe"
        leader.get_partition("orders", 0).log.append(
            key=expected_key,
            value=expected_value,
        )

        worker.sync_once()
        records = follower.get_partition("orders", 0).log.read(0, 1)
        assert len(records) == 1
        assert records[0].key == expected_key
        assert records[0].value == expected_value
    finally:
        worker.stop()
        leader.close()
        follower.close()
