"""Benchmark sequential append throughput and sparse-index vs linear-scan lookup latency."""

from __future__ import annotations

import statistics
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from minikafka.storage import PartitionLog


def run_benchmark(num_records: int = 10_000, payload_bytes: int = 1000, lookups: int = 100) -> None:
    payload = b"x" * payload_bytes
    with tempfile.TemporaryDirectory() as tmp:
        log = PartitionLog(
            tmp,
            max_segment_bytes=50 * 1024 * 1024,
            index_interval_bytes=4096,
        )
        try:
            t0 = time.perf_counter()
            for i in range(num_records):
                log.append(key=f"k-{i % 100}".encode("utf-8"), value=payload)
            write_elapsed = time.perf_counter() - t0

            total_mb = (num_records * payload_bytes) / 1_000_000
            write_rate = num_records / write_elapsed
            write_mb_s = total_mb / write_elapsed

            target_offset = int(num_records * 0.95)

            scan_latencies_ms: list[float] = []
            for _ in range(lookups):
                s0 = time.perf_counter()
                recs = log.read(target_offset, max_records=1, use_index=False)
                scan_latencies_ms.append((time.perf_counter() - s0) * 1000)
                assert recs and recs[0].offset == target_offset

            idx_latencies_ms: list[float] = []
            for _ in range(lookups):
                s0 = time.perf_counter()
                recs = log.read(target_offset, max_records=1, use_index=True)
                idx_latencies_ms.append((time.perf_counter() - s0) * 1000)
                assert recs and recs[0].offset == target_offset

            avg_scan = statistics.mean(scan_latencies_ms)
            avg_idx = statistics.mean(idx_latencies_ms)
            speedup = avg_scan / avg_idx if avg_idx > 0 else 0.0

            print("=== Mini-Kafka Storage Benchmark ===")
            print(f"Records written      : {num_records:,} ({payload_bytes} B payload)")
            print(f"Append throughput    : {write_rate:,.0f} records/s ({write_mb_s:.2f} MB/s)")
            print(f"Index entries stored : {log.active_segment.index.entry_count:,}")
            print(f"Linear scan (avg)    : {avg_scan:.3f} ms (offset {target_offset})")
            print(f"Sparse index (avg)   : {avg_idx:.3f} ms (offset {target_offset})")
            print(f"Speedup              : {speedup:.1f}x faster with sparse index")
        finally:
            log.close()


if __name__ == "__main__":
    run_benchmark()
