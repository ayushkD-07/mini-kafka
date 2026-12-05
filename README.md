# Mini-Kafka: Replicated Commit Log

A Python + FastAPI implementation of a disk-backed, replicated commit log inspired by Apache Kafka, featuring binary log segmentation, sparse offset indexing, consumer group offset tracking, and Leader-Follower replication.

## Architecture

```mermaid
flowchart LR
    P["Producers\n(Key Hash / Round-Robin,\nIdempotent seq, acks=0/1/all)"] -->|HTTP POST| L["Leader Broker\n(FastAPI + Broker Core)"]
    L -->|"Append + CRC32"| SEG["Rolling Segments\n(.log + .index)"]
    F1["Follower Broker 1\n(ReplicationWorker)"] -->|"GET /internal/replicate"| L
    F2["Follower Broker 2\n(ReplicationWorker)"] -->|"GET /internal/replicate"| L
    C["Consumer Groups\n(Offsets < High Watermark)"] -->|"GET /consume\nPOST /consumers/.../offsets"| L
```

## Key Features
- **Binary Append-Only Storage (`minikafka/storage.py`):** Length-prefixed binary framing (`29B` big-endian header) with `CRC32` corruption detection, automatic segment rotation, crash recovery, and `O(1)` closed-segment retention cleanup.
- **Sparse Offset Index (`SparseIndex`):** Maps `(relative_offset -> byte_position)` every `4 KB`, enabling `O(log N)` binary search instead of `O(N)` full-file scans.
- **Topics, Partitions & Consumer Groups (`minikafka/broker.py`):** `CRC32(key)` partition routing for per-key ordering, round-robin fallback, deterministic partition assignment, and atomic persisted consumer offsets.
- **Leader-Follower Replication & ISR (`minikafka/replication.py`):** Background pull replication, In-Sync Replica (`ISR`) lag tracking, High Watermark (`HW`) read gating, `acks="all"` durability enforcement, idempotent producer deduplication, and `leader_epoch` failover with divergent-tail truncation.

## Project Structure
```text
mini-kafka/
  minikafka/
    storage.py       # Binary framing, CRC32, Segment, SparseIndex, PartitionLog
    broker.py        # Topics, partitions, key routing, ISR, HW, idempotency, offsets
    replication.py   # Background Follower pull worker & divergent-tail truncation
    api.py           # FastAPI HTTP endpoints
    server.py        # Uvicorn CLI node entrypoint
  scripts/
    benchmark.py     # Write throughput & linear-scan vs sparse-index benchmark
    demo_cluster.py  # 3-broker local cluster demo with acks=all & leader crash failover
  tests/
    test_storage.py
    test_broker.py
    test_replication.py
  docs/
    design.md        # Capacity estimates, byte layout, architecture & CAP trade-offs
```

## Quickstart

### 1. Setup Environment
```powershell
uv venv .venv --python 3.13
uv pip install -r requirements.txt --python .\.venv\Scripts\python.exe
```

### 2. Run the Test Suite (16 Tests)
```powershell
.\.venv\Scripts\python.exe -m pytest -v
```

### 3. Run the Storage & Index Benchmark
```powershell
.\.venv\Scripts\python.exe scripts\benchmark.py
```

Measured local results (`10,000` records, `1,000 B` payload, `4 KB` sparse index interval):
| Metric | Measured Result |
| :--- | :--- |
| Sequential Append Throughput | **126,785 records/s** (`126.79 MB/s`) |
| Sparse Index Entries Stored | `2,500` entries |
| Linear Scan Latency (`offset=9500`) | `18.679 ms` |
| Sparse Index Latency (`offset=9500`) | `0.074 ms` (**254.1x faster**) |

### 4. Run the 3-Broker Replication & Failover Demo
```powershell
.\.venv\Scripts\python.exe scripts\demo_cluster.py
```
Starts 3 local `uvicorn` brokers (`8101`, `8102`, `8103`), writes records with `acks="all"`, terminates the Leader (`broker-1`), promotes `broker-2` (`epoch=2`), and verifies zero committed data loss.
