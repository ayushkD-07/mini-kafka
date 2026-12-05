"""FastAPI HTTP transport layer for a mini-Kafka broker."""

from __future__ import annotations

import base64
from typing import Literal

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

from minikafka.broker import (
    Broker,
    DuplicateSequenceError,
    NotEnoughReplicasError,
    NotLeaderError,
    PartitionNotFoundError,
    TopicNotFoundError,
    UnexpectedFollowerError,
    assign_partitions,
)


class CreateTopicRequest(BaseModel):
    topic: str = Field(..., min_length=1)
    num_partitions: int = Field(default=1, ge=1, le=64)
    role: Literal["leader", "follower"] = "leader"
    leader_url: str | None = None
    expected_followers: list[str] = Field(default_factory=list)
    min_insync_replicas: int = Field(default=1, ge=1)
    isr_lag_timeout_ms: int = Field(default=5000, ge=100)


class ProduceRequest(BaseModel):
    value: str
    key: str | None = None
    acks: Literal["0", "1", "all"] = "1"
    producer_id: str | None = None
    seq: int | None = Field(default=None, ge=0)


class CommitOffsetRequest(BaseModel):
    topic: str
    partition_id: int = Field(..., ge=0)
    offset: int = Field(..., ge=0)


class PromoteRequest(BaseModel):
    expected_followers: list[str] = Field(default_factory=list)


def create_app(broker: Broker) -> FastAPI:
    """Create a FastAPI app wrapping the given Broker instance."""
    app = FastAPI(title=f"Mini-Kafka Broker ({broker.broker_id})", version="1.0.0")
    app.state.broker = broker

    @app.get("/health")
    def health() -> dict:
        return {"status": "ok", "broker_id": broker.broker_id}

    @app.post("/topics", status_code=201)
    def create_topic(req: CreateTopicRequest) -> dict:
        try:
            broker.create_topic(
                topic=req.topic,
                num_partitions=req.num_partitions,
                role=req.role,
                leader_url=req.leader_url,
                expected_followers=set(req.expected_followers),
                min_insync_replicas=req.min_insync_replicas,
                isr_lag_timeout_ms=req.isr_lag_timeout_ms,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return broker.get_metadata(req.topic)

    @app.get("/topics/{topic}/metadata")
    def get_metadata(topic: str) -> dict:
        try:
            return broker.get_metadata(topic)
        except TopicNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.post("/topics/{topic}/produce", status_code=201)
    def produce_auto_partition(topic: str, req: ProduceRequest) -> dict:
        return _handle_produce(topic, None, req)

    @app.post("/topics/{topic}/partitions/{partition_id}/produce", status_code=201)
    def produce_to_partition(topic: str, partition_id: int, req: ProduceRequest) -> dict:
        return _handle_produce(topic, partition_id, req)

    def _handle_produce(topic: str, partition_id: int | None, req: ProduceRequest) -> dict:
        try:
            pid, rec, deduplicated = broker.produce(
                topic=topic,
                value=req.value,
                key=req.key,
                partition_id=partition_id,
                acks=req.acks,
                producer_id=req.producer_id,
                seq=req.seq,
            )
            return {
                "topic": topic,
                "partition": pid,
                "offset": rec.offset,
                "timestamp_ms": rec.timestamp_ms,
                "deduplicated": deduplicated,
            }
        except (TopicNotFoundError, PartitionNotFoundError) as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except DuplicateSequenceError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except (NotLeaderError, NotEnoughReplicasError) as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc

    @app.get("/topics/{topic}/partitions/{partition_id}/consume")
    def consume(
        topic: str,
        partition_id: int,
        offset: int = Query(default=0, ge=0),
        max_records: int = Query(default=100, ge=1, le=5000),
    ) -> dict:
        try:
            records, hw, leo = broker.consume(
                topic=topic,
                partition_id=partition_id,
                offset=offset,
                max_records=max_records,
                include_uncommitted=False,
            )
        except (TopicNotFoundError, PartitionNotFoundError) as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

        return {
            "topic": topic,
            "partition": partition_id,
            "high_watermark": hw,
            "log_end_offset": leo,
            "records": [
                {
                    "offset": r.offset,
                    "timestamp_ms": r.timestamp_ms,
                    "key": r.key.decode("utf-8", errors="replace"),
                    "value": r.value.decode("utf-8", errors="replace"),
                }
                for r in records
            ],
        }

    @app.get("/internal/replicate/{topic}/{partition_id}")
    def internal_replicate(
        topic: str,
        partition_id: int,
        offset: int = Query(default=0, ge=0),
        follower_id: str = Query(...),
        max_records: int = Query(default=100, ge=1, le=5000),
    ) -> dict:
        """Internal endpoint used by Follower brokers to fetch records and report progress."""
        try:
            records, _, leo = broker.consume(
                topic=topic,
                partition_id=partition_id,
                offset=offset,
                max_records=max_records,
                include_uncommitted=True,
            )
            # Follower reporting `offset` means it already has everything up to `offset - 1`.
            hw = broker.record_follower_fetch(
                topic=topic,
                partition_id=partition_id,
                follower_id=follower_id,
                follower_next_offset=offset,
            )
            state = broker.get_partition(topic, partition_id)
        except (TopicNotFoundError, PartitionNotFoundError) as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except UnexpectedFollowerError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc

        return {
            "topic": topic,
            "partition": partition_id,
            "leader_epoch": state.leader_epoch,
            "high_watermark": hw,
            "log_end_offset": leo,
            "records": [
                {
                    "offset": r.offset,
                    "timestamp_ms": r.timestamp_ms,
                    "key_b64": base64.b64encode(r.key).decode("ascii"),
                    "value_b64": base64.b64encode(r.value).decode("ascii"),
                }
                for r in records
            ],
        }

    @app.post("/internal/promote/{topic}/{partition_id}")
    def promote(topic: str, partition_id: int, req: PromoteRequest) -> dict:
        try:
            broker.promote_to_leader(
                topic=topic,
                partition_id=partition_id,
                expected_followers=set(req.expected_followers),
            )
            return broker.get_metadata(topic)
        except (TopicNotFoundError, PartitionNotFoundError) as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.post("/consumers/{group_id}/offsets")
    def commit_consumer_offset(group_id: str, req: CommitOffsetRequest) -> dict:
        broker.offset_store.commit(group_id, req.topic, req.partition_id, req.offset)
        return {
            "group_id": group_id,
            "topic": req.topic,
            "partition_id": req.partition_id,
            "committed_offset": req.offset,
        }

    @app.get("/consumers/{group_id}/offsets")
    def get_consumer_offset(
        group_id: str,
        topic: str = Query(...),
        partition_id: int = Query(..., ge=0),
    ) -> dict:
        committed = broker.offset_store.fetch(group_id, topic, partition_id)
        return {
            "group_id": group_id,
            "topic": topic,
            "partition_id": partition_id,
            "committed_offset": committed,
        }

    @app.get("/consumers/{group_id}/assignment")
    def get_consumer_assignment(
        group_id: str,
        topic: str = Query(...),
        members: str = Query(..., description="Comma-separated consumer member IDs"),
    ) -> dict:
        try:
            meta = broker.get_metadata(topic)
        except TopicNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

        member_list = [m.strip() for m in members.split(",") if m.strip()]
        return {
            "group_id": group_id,
            "topic": topic,
            "assignments": assign_partitions(member_list, meta["num_partitions"]),
        }

    return app
