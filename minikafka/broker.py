"""Broker core: topic/partition management, key routing, consumer offsets, idempotency, and ISR state."""

from __future__ import annotations

import json
import os
import threading
import time
import zlib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

from minikafka.storage import PartitionLog, Record


class TopicNotFoundError(Exception):
    """Raised when a requested topic does not exist on this broker."""


class PartitionNotFoundError(Exception):
    """Raised when a requested partition ID does not exist."""


class NotLeaderError(Exception):
    """Raised when a write targets a follower replica instead of the partition leader."""

    def __init__(self, leader_url: str | None = None) -> None:
        self.leader_url = leader_url
        super().__init__(f"Broker is not leader for partition (leader={leader_url})")


class NotEnoughReplicasError(Exception):
    """Raised when acks='all' cannot be satisfied because ISR < min_insync_replicas."""


class UnexpectedFollowerError(Exception):
    """Raised when an unconfigured broker reports replication progress."""


class DuplicateSequenceError(Exception):
    """Raised internally when a producer sends an out-of-order sequence number."""


@dataclass
class FollowerProgress:
    """Leader's view of a follower replica's replication cursor."""

    broker_id: str
    next_offset: int = 0
    last_fetch_ms: int = 0


@dataclass
class PartitionState:
    """Runtime + storage state for a single topic-partition hosted on this broker."""

    topic: str
    partition_id: int
    log: PartitionLog
    broker_id: str
    role: Literal["leader", "follower"] = "leader"
    leader_url: str | None = None
    leader_epoch: int = 1
    expected_followers: set[str] = field(default_factory=set)
    min_insync_replicas: int = 1
    isr_lag_timeout_ms: int = 5000
    isr: set[str] = field(default_factory=set)
    follower_progress: dict[str, FollowerProgress] = field(default_factory=dict)
    high_watermark: int = 0
    producer_sequences: dict[str, tuple[int, int]] = field(default_factory=dict)
    lock: threading.Condition = field(default_factory=threading.Condition)

    def __post_init__(self) -> None:
        if not self.isr:
            self.isr = {self.broker_id}
        if self.role == "leader" and not self.expected_followers:
            # Single-broker mode: all locally appended records are immediately committed.
            self.high_watermark = self.log.next_offset


class ConsumerOffsetStore:
    """Durable JSON-backed store for consumer group committed offsets."""

    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._offsets: dict[str, int] = {}
        self._load()

    @staticmethod
    def _key(group_id: str, topic: str, partition_id: int) -> str:
        return f"{group_id}::{topic}::{partition_id}"

    def _load(self) -> None:
        if self.path.exists():
            with open(self.path, "r", encoding="utf-8") as f:
                data = json.load(f)
                self._offsets = {k: int(v) for k, v in data.items()}

    def _save_locked(self) -> None:
        tmp_path = self.path.with_suffix(".tmp")
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(self._offsets, f, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, self.path)

    def commit(self, group_id: str, topic: str, partition_id: int, offset: int) -> None:
        if offset < 0:
            raise ValueError("Committed offset must be non-negative")
        with self._lock:
            self._offsets[self._key(group_id, topic, partition_id)] = offset
            self._save_locked()

    def fetch(self, group_id: str, topic: str, partition_id: int) -> int | None:
        with self._lock:
            return self._offsets.get(self._key(group_id, topic, partition_id))


def assign_partitions(members: list[str], num_partitions: int) -> dict[str, list[int]]:
    """Deterministic round-robin assignment of partitions across consumer group members."""
    if not members:
        return {}
    sorted_members = sorted(members)
    assignment: dict[str, list[int]] = {m: [] for m in sorted_members}
    for pid in range(num_partitions):
        owner = sorted_members[pid % len(sorted_members)]
        assignment[owner].append(pid)
    return assignment


class Broker:
    """Manages topics, partitions, produce/consume operations, offsets, and replication state."""

    def __init__(
        self,
        broker_id: str = "broker-1",
        data_dir: str | Path = "data/broker-1",
        max_segment_bytes: int = 1024 * 1024,
        index_interval_bytes: int = 4096,
    ) -> None:
        self.broker_id = broker_id
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.max_segment_bytes = max_segment_bytes
        self.index_interval_bytes = index_interval_bytes

        self._lock = threading.RLock()
        self._topics: dict[str, dict[int, PartitionState]] = {}
        self._rr_counters: dict[str, int] = {}
        self.offset_store = ConsumerOffsetStore(self.data_dir / "consumer_offsets.json")
        self._metadata_path = self.data_dir / "topics_metadata.json"
        self._load_persisted_topics()

    def _load_persisted_topics(self) -> None:
        if not self._metadata_path.exists():
            return
        with open(self._metadata_path, "r", encoding="utf-8") as f:
            meta = json.load(f)
        for topic, info in meta.items():
            num_partitions = int(info["num_partitions"])
            saved_parts = info.get("partitions", {})
            first = saved_parts.get("0", {})
            followers = set(first.get("expected_followers", []))
            self._init_topic_locked(
                topic,
                num_partitions,
                role=first.get("role", "leader"),
                leader_url=first.get("leader_url"),
                expected_followers=followers,
                min_insync_replicas=int(first.get("min_insync_replicas", 1)),
                isr_lag_timeout_ms=int(first.get("isr_lag_timeout_ms", 5000)),
                persist=False,
            )
            for pid, state in self._topics[topic].items():
                part_meta = saved_parts.get(str(pid), first)
                state.role = part_meta.get("role", state.role)
                state.leader_url = part_meta.get("leader_url", state.leader_url)
                state.leader_epoch = int(part_meta.get("leader_epoch", state.leader_epoch))
                state.expected_followers = set(part_meta.get("expected_followers", followers))
                state.min_insync_replicas = int(
                    part_meta.get("min_insync_replicas", state.min_insync_replicas)
                )
                state.isr_lag_timeout_ms = int(
                    part_meta.get("isr_lag_timeout_ms", state.isr_lag_timeout_ms)
                )
                # A restarted broker must hear from replicas again before treating
                # their progress as current. The high watermark is rebuilt by polling.
                state.isr = {self.broker_id}
                state.follower_progress = {
                    fid: FollowerProgress(broker_id=fid)
                    for fid in state.expected_followers
                }
                state.high_watermark = (
                    state.log.next_offset
                    if state.role == "leader" and not state.expected_followers
                    else 0
                )

    def _save_metadata_locked(self) -> None:
        payload = {
            topic: {
                "num_partitions": len(parts),
                "partitions": {
                    str(pid): {
                        "role": state.role,
                        "leader_url": state.leader_url,
                        "leader_epoch": state.leader_epoch,
                        "expected_followers": sorted(state.expected_followers),
                        "min_insync_replicas": state.min_insync_replicas,
                        "isr_lag_timeout_ms": state.isr_lag_timeout_ms,
                    }
                    for pid, state in parts.items()
                },
            }
            for topic, parts in self._topics.items()
        }
        tmp = self._metadata_path.with_suffix(".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self._metadata_path)

    def create_topic(
        self,
        topic: str,
        num_partitions: int = 1,
        role: Literal["leader", "follower"] = "leader",
        leader_url: str | None = None,
        expected_followers: set[str] | None = None,
        min_insync_replicas: int = 1,
        isr_lag_timeout_ms: int = 5000,
    ) -> dict[int, PartitionState]:
        if not topic or "/" in topic or ".." in topic:
            raise ValueError("Invalid topic name")
        if num_partitions <= 0:
            raise ValueError("num_partitions must be positive")
        with self._lock:
            return self._init_topic_locked(
                topic=topic,
                num_partitions=num_partitions,
                role=role,
                leader_url=leader_url,
                expected_followers=expected_followers,
                min_insync_replicas=min_insync_replicas,
                isr_lag_timeout_ms=isr_lag_timeout_ms,
                persist=True,
            )

    def _init_topic_locked(
        self,
        topic: str,
        num_partitions: int,
        role: Literal["leader", "follower"] = "leader",
        leader_url: str | None = None,
        expected_followers: set[str] | None = None,
        min_insync_replicas: int = 1,
        isr_lag_timeout_ms: int = 5000,
        persist: bool = True,
    ) -> dict[int, PartitionState]:
        if topic in self._topics:
            return self._topics[topic]

        partitions: dict[int, PartitionState] = {}
        followers = set(expected_followers or set())
        now_ms = int(time.time() * 1000)

        for pid in range(num_partitions):
            part_dir = self.data_dir / f"{topic}-{pid}"
            log = PartitionLog(
                part_dir,
                max_segment_bytes=self.max_segment_bytes,
                index_interval_bytes=self.index_interval_bytes,
            )
            progress = {
                fid: FollowerProgress(broker_id=fid, next_offset=0, last_fetch_ms=now_ms)
                for fid in followers
            }
            initial_isr = {self.broker_id} | followers if role == "leader" else {self.broker_id}
            partitions[pid] = PartitionState(
                topic=topic,
                partition_id=pid,
                log=log,
                broker_id=self.broker_id,
                role=role,
                leader_url=leader_url,
                expected_followers=followers,
                min_insync_replicas=min_insync_replicas,
                isr_lag_timeout_ms=isr_lag_timeout_ms,
                isr=initial_isr,
                follower_progress=progress,
                high_watermark=log.next_offset if (role == "leader" and not followers) else 0,
            )

        self._topics[topic] = partitions
        self._rr_counters.setdefault(topic, 0)
        if persist:
            self._save_metadata_locked()
        return partitions

    def get_partition(self, topic: str, partition_id: int) -> PartitionState:
        with self._lock:
            if topic not in self._topics:
                raise TopicNotFoundError(f"Unknown topic: {topic}")
            parts = self._topics[topic]
            if partition_id not in parts:
                raise PartitionNotFoundError(f"Unknown partition {partition_id} for {topic}")
            return parts[partition_id]

    def choose_partition(self, topic: str, key: str | None) -> int:
        """Route by hash(key) if key is provided, else round-robin across partitions."""
        with self._lock:
            if topic not in self._topics:
                raise TopicNotFoundError(f"Unknown topic: {topic}")
            num_partitions = len(self._topics[topic])
            if key:
                return (zlib.crc32(key.encode("utf-8")) & 0xFFFFFFFF) % num_partitions
            idx = self._rr_counters[topic] % num_partitions
            self._rr_counters[topic] += 1
            return idx

    def produce(
        self,
        topic: str,
        value: str,
        key: str | None = None,
        partition_id: int | None = None,
        acks: Literal["0", "1", "all"] = "1",
        producer_id: str | None = None,
        seq: int | None = None,
        ack_timeout_ms: int = 3000,
    ) -> tuple[int, Record, bool]:
        """Append a record to a partition and return (partition_id, Record, deduplicated)."""
        if partition_id is None:
            partition_id = self.choose_partition(topic, key)

        state = self.get_partition(topic, partition_id)
        key_bytes = key.encode("utf-8") if key is not None else b""
        value_bytes = value.encode("utf-8")

        with state.lock:
            if state.role != "leader":
                raise NotLeaderError(state.leader_url)

            # Idempotent producer check: return cached offset on retry of same (producer_id, seq)
            if producer_id is not None and seq is not None:
                prev = state.producer_sequences.get(producer_id)
                if prev is not None:
                    last_seq, last_offset = prev
                    if seq == last_seq:
                        existing = state.log.read(last_offset, max_records=1)
                        if existing:
                            return partition_id, existing[0], True
                    elif seq < last_seq:
                        raise DuplicateSequenceError(
                            f"Stale sequence {seq} < last_seq {last_seq} for {producer_id}"
                        )

            if acks == "all":
                self._refresh_isr_locked(state)
                if len(state.isr) < state.min_insync_replicas:
                    raise NotEnoughReplicasError(
                        f"ISR {len(state.isr)} < min_insync_replicas {state.min_insync_replicas}"
                    )

            record = state.log.append(key=key_bytes, value=value_bytes)
            if producer_id is not None and seq is not None:
                state.producer_sequences[producer_id] = (seq, record.offset)

            if not state.expected_followers:
                state.high_watermark = state.log.next_offset
                state.lock.notify_all()
            elif acks == "all":
                deadline = time.monotonic() + (ack_timeout_ms / 1000.0)
                while state.high_watermark <= record.offset:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise NotEnoughReplicasError(
                            f"Timed out waiting for ISR replication at offset {record.offset}"
                        )
                    state.lock.wait(timeout=remaining)

            return partition_id, record, False

    def consume(
        self,
        topic: str,
        partition_id: int,
        offset: int = 0,
        max_records: int = 100,
        include_uncommitted: bool = False,
    ) -> tuple[list[Record], int, int]:
        """Return (records, high_watermark, log_end_offset).

        Consumers only read committed records (offset < high_watermark) unless
        include_uncommitted=True (used by follower replicas pulling from leader).
        """
        state = self.get_partition(topic, partition_id)
        with state.lock:
            hw = state.high_watermark
            leo = state.log.next_offset
            if include_uncommitted:
                records = state.log.read(offset, max_records=max_records)
            else:
                if hw <= 0 or offset >= hw:
                    records = []
                else:
                    records = state.log.read(
                        offset,
                        max_records=max_records,
                        max_offset=hw - 1,
                    )
            return records, hw, leo

    def record_follower_fetch(
        self,
        topic: str,
        partition_id: int,
        follower_id: str,
        follower_next_offset: int,
    ) -> int:
        """Update follower replication progress, ISR membership, and High Watermark."""
        state = self.get_partition(topic, partition_id)
        now_ms = int(time.time() * 1000)
        with state.lock:
            if state.role != "leader":
                return state.high_watermark
            if follower_id not in state.expected_followers:
                raise UnexpectedFollowerError(
                    f"Broker {follower_id!r} is not configured as a follower"
                )

            state.follower_progress[follower_id] = FollowerProgress(
                broker_id=follower_id,
                # A stale replica may report an offset beyond this leader's log.
                # It must first truncate its divergent tail before counting as caught up.
                next_offset=min(follower_next_offset, state.log.next_offset),
                last_fetch_ms=now_ms,
            )
            self._refresh_isr_locked(state, now_ms=now_ms)
            self._advance_hw_locked(state)
            state.lock.notify_all()
            return state.high_watermark

    def _refresh_isr_locked(self, state: PartitionState, now_ms: int | None = None) -> None:
        now = now_ms if now_ms is not None else int(time.time() * 1000)
        new_isr = {self.broker_id}
        for fid, prog in state.follower_progress.items():
            within_time = (now - prog.last_fetch_ms) <= state.isr_lag_timeout_ms
            if within_time:
                new_isr.add(fid)
        state.isr = new_isr

    def _advance_hw_locked(self, state: PartitionState) -> None:
        if not state.expected_followers:
            state.high_watermark = state.log.next_offset
            return

        # High Watermark is the minimum next_offset across all In-Sync Replicas.
        offsets = [state.log.next_offset]
        for fid in state.isr:
            if fid == self.broker_id:
                continue
            prog = state.follower_progress.get(fid)
            offsets.append(prog.next_offset if prog else 0)
        candidate_hw = min(offsets)
        if candidate_hw > state.high_watermark:
            state.high_watermark = candidate_hw

    def promote_to_leader(self, topic: str, partition_id: int, expected_followers: set[str] | None = None) -> None:
        """Promote a follower replica to Leader (incrementing leader_epoch)."""
        state = self.get_partition(topic, partition_id)
        now_ms = int(time.time() * 1000)
        with state.lock:
            state.role = "leader"
            state.leader_url = None
            state.leader_epoch += 1
            if expected_followers is not None:
                state.expected_followers = set(expected_followers)
            state.follower_progress = {
                fid: FollowerProgress(broker_id=fid, next_offset=0, last_fetch_ms=now_ms)
                for fid in state.expected_followers
            }
            state.isr = {self.broker_id}
            if not state.expected_followers:
                state.high_watermark = state.log.next_offset
            state.lock.notify_all()
        # Persist the role and epoch after releasing the partition lock. Metadata
        # serialization takes the broker lock and must not invert the lock order.
        with self._lock:
            self._save_metadata_locked()

    def get_metadata(self, topic: str) -> dict:
        with self._lock:
            if topic not in self._topics:
                raise TopicNotFoundError(f"Unknown topic: {topic}")
            parts_info = []
            for pid, st in sorted(self._topics[topic].items()):
                with st.lock:
                    if st.role == "leader":
                        self._refresh_isr_locked(st)
                    parts_info.append(
                        {
                            "partition_id": pid,
                            "role": st.role,
                            "leader_url": st.leader_url,
                            "leader_epoch": st.leader_epoch,
                            "isr": sorted(st.isr),
                            "high_watermark": st.high_watermark,
                            "log_end_offset": st.log.next_offset,
                            "earliest_offset": st.log.earliest_offset,
                        }
                    )
            return {
                "broker_id": self.broker_id,
                "topic": topic,
                "num_partitions": len(parts_info),
                "partitions": parts_info,
            }

    def close(self) -> None:
        with self._lock:
            for parts in self._topics.values():
                for st in parts.values():
                    st.log.close()
