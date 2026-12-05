"""Leader-Follower replication client and background sync worker."""

from __future__ import annotations

import base64
import threading
from typing import Callable

import httpx

from minikafka.broker import Broker
from minikafka.storage import Record


class ReplicationWorker:
    """Polls Leader brokers for all follower partitions hosted on this Broker."""

    def __init__(
        self,
        broker: Broker,
        poll_interval_s: float = 0.05,
        client_factory: Callable[[str], httpx.Client] | None = None,
    ) -> None:
        self.broker = broker
        self.poll_interval_s = poll_interval_s
        self._client_factory = client_factory or (
            lambda base_url: httpx.Client(base_url=base_url, timeout=2.0)
        )
        self._clients: dict[str, httpx.Client] = {}
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

    def _get_client(self, leader_url: str) -> httpx.Client:
        client = self._clients.get(leader_url)
        if client is None:
            client = self._client_factory(leader_url)
            self._clients[leader_url] = client
        return client

    def sync_once(self) -> int:
        """Pull new records for every follower partition once. Returns total records synced."""
        synced = 0
        with self.broker._lock:
            follower_states = [
                st
                for parts in self.broker._topics.values()
                for st in parts.values()
                if st.role == "follower" and st.leader_url
            ]

        for st in follower_states:
            assert st.leader_url is not None
            client = self._get_client(st.leader_url)
            with st.lock:
                next_offset = st.log.next_offset

            try:
                resp = client.get(
                    f"/internal/replicate/{st.topic}/{st.partition_id}",
                    params={
                        "offset": next_offset,
                        "follower_id": self.broker.broker_id,
                        "max_records": 200,
                    },
                )
                if resp.status_code != 200:
                    continue
                payload = resp.json()
            except httpx.HTTPError:
                continue

            leader_leo = int(payload["log_end_offset"])
            leader_hw = int(payload["high_watermark"])
            records = payload["records"]

            with st.lock:
                if st.role != "follower":
                    continue
                # Truncate divergent tail if a new leader has a shorter log.
                if leader_leo < st.log.next_offset:
                    st.log.truncate_from(leader_leo)
                for item in records:
                    rec = Record(
                        offset=int(item["offset"]),
                        timestamp_ms=int(item["timestamp_ms"]),
                        key=base64.b64decode(item["key_b64"], validate=True),
                        value=base64.b64decode(item["value_b64"], validate=True),
                    )
                    st.log.append_replicated(rec)
                    synced += 1
                st.high_watermark = min(leader_hw, st.log.next_offset)

        return synced

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._run_loop, daemon=True)
        self._thread.start()

    def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            self.sync_once()
            self._stop_event.wait(self.poll_interval_s)

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=2.0)
        for client in self._clients.values():
            client.close()
        self._clients.clear()
