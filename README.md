# Mini-Kafka: Replicated Commit Log

A Python + FastAPI implementation of a disk-backed, replicated commit log inspired by Apache Kafka, featuring binary log segmentation, sparse offset indexing, consumer offset persistence, and Leader-Follower replication across a manually configured local cluster.

## Architecture

```mermaid
flowchart LR
    P["Producers\n(Key Hash / Round-Robin,\nIdempotent seq, acks=0/1/all)"] -->|HTTP POST| L["Leader Broker\n(FastAPI + Broker Core)"]
    L -->|"Append + CRC32 + fsync"| SEG["Rolling Segments\n(.log + .index)"]
    F1["Follower Broker 1\n(ReplicationWorker)"] -->|"GET /internal/replicate"| L
    F2["Follower Broker 2\n(ReplicationWorker)"] -->|"GET /internal/replicate"| L
    C["Consumer Groups\n(Offsets < High Watermark)"] -->|"GET /consume\nPOST /consumers/.../offsets"| L
```

## Key Features
- **Binary Append-Only Storage (`minikafka/storage.py`):** Length-prefixed big-endian record framing (`29B` header) with `CRC32` corruption detection, bounded key/value limits (`1 MB` / `16 MB`), automatic segment rotation, per-record `os.fsync()`, crash recovery from intact segments, and `O(1)` closed-segment retention cleanup (`PartitionLog.enforce_retention`).
- **Sparse Offset Index (`SparseIndex`):** Maps `(relative_offset -> byte_position)` every `4 KB`, enabling `O(log N)` binary search instead of `O(N)` full-file scans.
- **Topics, Partitions & Consumer Groups (`minikafka/broker.py`):** `CRC32(key)` partition routing for per-key ordering, round-robin fallback, deterministic partition assignment, and atomic persisted consumer offsets (`os.replace`).
- **Leader-Follower Replication & ISR (`minikafka/replication.py`):** Background pull replication with Base64-safe binary transfer, configured-follower tracking (`UnexpectedFollowerError` on unknown followers), High Watermark (`HW`) read gating, `acks="all"` waiting, divergent-tail truncation, and persisted replica roles and epochs across restarts (with manual leader promotion via `/internal/promote`).
- **Idempotency (`producer_id` + `seq`):** Per-partition in-memory deduplication of retried produce requests within a broker process lifetime.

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
    demo_cluster.py  # 3-broker local cluster demo with acks=all & manual promotion
  tests/
    test_storage.py
    test_broker.py
    test_replication.py
  docs/
    design.md        # Capacity estimates, byte layout, architecture & trade-offs
```

## Quickstart

### 1. Setup Environment
```powershell
uv venv .venv --python 3.13
uv pip install -r requirements.txt --python .\.venv\Scripts\python.exe
```

### 2. Run the Test Suite (19 Tests)
```powershell
.\.venv\Scripts\python.exe -m pytest -v
```

### 3. Run the Storage & Index Benchmark
```powershell
.\.venv\Scripts\python.exe scripts\benchmark.py
```

Measured local results (`10,000` records, `1,000 B` payload, `4 KB` sparse index interval, with per-record `os.fsync()` enabled):
| Metric | Measured Result |
| :--- | :--- |
| Sequential Append Throughput | **3,139 records/s** (`3.14 MB/s`) |
| Sparse Index Entries Stored | `2,500` entries |
| Linear Scan Latency (`offset=9500`) | `18.569 ms` |
| Sparse Index Latency (`offset=9500`) | `0.078 ms` (**236.9x faster**) |

### 4. Run the 3-Broker Replication & Promotion Demo
```powershell
.\.venv\Scripts\python.exe scripts\demo_cluster.py
```
Starts 3 local `uvicorn` brokers (`8101`, `8102`, `8103`), writes records with `acks="all"`, terminates `broker-1`, promotes `broker-2` (`epoch=2`) via `/internal/promote`, and verifies replicated records and continued writes.
