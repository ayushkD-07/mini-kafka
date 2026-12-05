# Mini-Kafka: Replicated Commit Log - System Design

## 1. Overview & Design Goals
Unlike a traditional message queue that deletes a message once one worker pops it, a **commit log** appends records sequentially to numbered positions (**offsets**). Multiple independent **consumers** can read the same stream at their own pace and replay history within the retention window.

### Functional Scope
- **Produce (Append):** Producers append a message (value + optional key) to a topic/partition and receive the assigned sequential `offset`.
- **Consume (Fetch):** Consumers fetch committed records starting from any `offset`; multiple consumer groups read independently without mutating the log.
- **Consumer Offset Tracking:** Persist committed offsets per consumer group so consumers resume cleanly after restarts.
- **Replication & Retention:** Replicate partitions across manually configured leader/follower brokers and support segment deletion by age or total byte budget.

### Non-Functional Targets
- **Per-Partition Ordering:** Records within a partition are strictly ordered by offset (trading global cross-partition ordering for horizontal scalability).
- **Durability:** Appends flush and call `os.fsync()` on disk, and `acks="all"` waits for replication across configured In-Sync Replicas (`ISR`).
- **Sequential I/O & Fast Seeks:** Append-only disk writes paired with a sparse offset index (`O(log N)` seek + short scan).

---

## 2. Capacity & Sizing Estimates (Target Cluster Model)

### Reference Workload Assumptions
- Average write rate: `100,000` messages/sec (`10^5` msgs/sec)
- Average message size: `1 KB` (`1,000 bytes`)
- Consumer fan-out (`Read : Write`): `3 : 1` (3 independent consumer services read every message)
- Peak traffic multiplier: `2x` average
- Retention window: `7 days` (`1 day = 86,400 s`, approximated as `10^5 s` for order-of-magnitude sizing)
- Replication Factor (`RF`): `3` (`1` Leader + `2` Followers)
- Safe peak write limit per partition: `50 MB/sec`

### Throughput & Bandwidth (Base-10: `1 MB = 10^6 B`, `1 TB = 10^12 B`)
| Metric | Formula | Average | Peak (`2x`) |
| :--- | :--- | :--- | :--- |
| **Write Throughput** | `100,000 msgs/s x 1,000 B` | `100 MB/s` | `200 MB/s` |
| **Consumer Read Throughput** | `3 x Write Throughput` | `300 MB/s` | `600 MB/s` |
| **Internal Replication Bandwidth** | `2 Followers x Write Throughput` | `200 MB/s` | `400 MB/s` |
| **Total Leader Network Egress** | `Consumer Reads + Replication` | `500 MB/s` | `1,000 MB/s` (`1 GB/s`) |

### Storage & Partition Sizing
- **1 Day Raw Storage (`1x`):** `100 MB/s x 10^5 s = 10 TB/day` *(exact `86,400 s`: `8.64 TB/day`)*
- **7-Day Raw Storage (`1x`):** `7 x 10 TB = 70 TB` *(exact: `60.5 TB`)*
- **7-Day Replicated Storage (`RF = 3`):** `3 x 70 TB = 210 TB` *(exact: `181.4 TB`)*
- **Minimum Partitions (for peak writes):** `200 MB/s / 50 MB/s per partition = 4 partitions`

---

## 3. Broker HTTP API (FastAPI)

> **Protocol Trade-off:** This implementation exposes REST/JSON endpoints externally for simplicity and observability while keeping on-disk storage binary. Production Kafka uses a custom binary TCP protocol with record-set batching to minimize serialization and HTTP overhead.

| Endpoint | Method | Purpose | Status Codes |
| :--- | :--- | :--- | :--- |
| `/topics` | `POST` | Create a topic with `num_partitions` and replication settings | `201 Created`, `400 Bad Request` |
| `/topics/{topic}/metadata` | `GET` | Return partition leaders, epochs, ISR, and watermarks | `200 OK`, `404 Not Found` |
| `/topics/{topic}/produce` | `POST` | Append record using `CRC32(key)` or round-robin routing | `201 Created`, `409 Conflict`, `503 Unavailable` |
| `/topics/{topic}/partitions/{pid}/produce` | `POST` | Append record to an explicit partition (`acks=0/1/all`) | `201 Created`, `404 Not Found`, `409 Conflict`, `503 Unavailable` |
| `/topics/{topic}/partitions/{pid}/consume` | `GET` | Fetch up to `max_records` below `high_watermark` | `200 OK`, `404 Not Found` |
| `/consumers/{group}/offsets` | `POST` / `GET` | Commit or fetch durable consumer group offsets | `200 OK` |
| `/consumers/{group}/assignment` | `GET` | Compute deterministic partition ownership for group members | `200 OK`, `404 Not Found` |
| `/internal/replicate/{topic}/{pid}` | `GET` | Follower pull endpoint for Base64-safe log replication and HW updates | `200 OK`, `403 Forbidden`, `404 Not Found` |
| `/internal/promote/{topic}/{pid}` | `POST` | Promote a follower replica to leader with bumped `leader_epoch` | `200 OK`, `404 Not Found` |

---

## 4. On-Disk Storage & Binary Format

### Directory & Segment Layout
Each `(topic, partition)` stores rolling fixed-max-size **segment files** (`.log`) paired with a **sparse offset index** (`.index`), named by the 20-digit zero-padded `base_offset`:

```text
data/
  orders-0/
    00000000000000000000.log      # Records starting at offset 0
    00000000000000000000.index    # Sparse index for segment 0
    00000000000000001000.log      # Rolled segment starting at offset 1000
    00000000000000001000.index    # Sparse index for segment 1000
```

- **O(1) retention cleanup:** Expired closed segments are unlinked directly from disk via `PartitionLog.enforce_retention()` without rewriting active data.
- **Fast segment selection:** Searching sorted `base_offset` filenames immediately narrows reads to the target segment file.

### Binary Record Format (29-Byte Big-Endian Header + Payload)
```text
+------------+--------+--------+--------------+---------+-----------+-------+-------------+
| Magic (1B) | CRC32  | Offset | Timestamp_ms | Key Len | Value Len | Key   | Value       |
|   0x01     |  (4B)  |  (8B)  |     (8B)     |  (4B)   |   (4B)    | (N B) |   (M B)     |
+------------+--------+--------+--------------+---------+-----------+-------+-------------+
```
- **CRC32 (`4B`):** Computed over `[Offset .. Value]` to detect silent disk corruption or partial writes (`CorruptRecordError`).
- **Size bounds:** Keys are bounded to `MAX_KEY_BYTES` (`1 MB`) and values to `MAX_VALUE_BYTES` (`16 MB`).

### Sparse Index Entry Format (8 Bytes Fixed)
Written once every `index_interval_bytes` (default `4,096` bytes):
```text
+----------------------+----------------------+
| Relative Offset (4B) | File Position (4B)   |
|  offset - base_offset|  byte offset in .log |
+----------------------+----------------------+
```
- Binary search (`bisect_right`) locates the nearest indexed byte position `<= target_offset`, reducing tail-offset read latency at offset `9,500` from `18.569 ms` to `0.078 ms` (**236.9x speedup** in local benchmarks).

---

## 5. Replication, ISR & Manual Promotion

```mermaid
flowchart LR
    P["Producer\n(key routing, acks=0/1/all,\nproducer_id + seq)"] -->|HTTP POST| L["Leader Broker\n(minikafka.api + Broker)"]
    L -->|"Append + CRC32 + fsync"| SEG["PartitionLog\n(.log + .index segments)"]
    F1["Follower Broker 1\n(ReplicationWorker)"] -->|"GET /internal/replicate"| L
    F2["Follower Broker 2\n(ReplicationWorker)"] -->|"GET /internal/replicate"| L
    C["Consumer Groups\n(independent offsets)"] -->|"GET /consume (<= HW)\nPOST /consumers/.../offsets"| L
```

- **In-Sync Replicas (`ISR`) & High Watermark (`HW`):** Configured followers pull records from the leader and report their `next_offset` (unconfigured follower IDs are rejected with `403`). The leader advances `high_watermark` to `min(next_offset across ISR)` and gates consumer reads to `offset < high_watermark`.
- **Acknowledgements (`acks`):** With `acks="all"`, the leader checks `len(isr) >= min_insync_replicas` (`503` otherwise) and waits on a condition variable until `high_watermark` passes the appended offset.
- **Idempotency:** `(producer_id, seq)` retries are deduplicated using a per-partition in-memory map for the lifetime of the broker process.
- **Promotion & Truncation:** Calling `/internal/promote` updates the replica role and increments `leader_epoch` (both persisted locally across restarts), and lagging replicas truncate divergent uncommitted suffixes via `truncate_from`.

---

## 6. Known Limitations & Failure Boundaries
- **No Consensus / Automatic Election:** Leader/follower topology is statically configured and promotion is triggered manually; there is no Raft/KRaft quorum, automatic leader election, or fencing of stale leaders.
- **Append Throughput Trade-off:** Per-record `os.fsync()` guarantees each append reaches disk (`3,139 records/s` locally) rather than batching group commits in the OS page cache.
- **Startup Recovery:** Intact segments are scanned on startup to rebuild `next_offset`; automatic torn-tail repair on a corrupted final record is not implemented.
- **Retention Wiring:** `PartitionLog.enforce_retention()` is implemented and tested at the storage layer, and is not scheduled automatically on a background timer by the broker.
