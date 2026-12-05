"""Unit tests for binary framing, CRC32, Segment, SparseIndex, retention, and PartitionLog."""

import io
from pathlib import Path

import pytest

from minikafka.storage import (
    HEADER_SIZE,
    CorruptRecordError,
    PartitionLog,
    Record,
    Segment,
    decode_record,
    encode_record,
)


def test_encode_decode_roundtrip_with_newlines() -> None:
    rec = Record(offset=7, timestamp_ms=1733392000123, key=b"u1", value=b"hello\nworld")
    raw = encode_record(rec)

    assert len(raw) == HEADER_SIZE + len(rec.key) + len(rec.value)

    buf = io.BytesIO(raw)
    decoded = decode_record(buf)
    assert decoded == rec
    assert decode_record(buf) is None


def test_encode_decode_empty_key() -> None:
    rec = Record(offset=0, timestamp_ms=1000, key=b"", value=b"only-value")
    buf = io.BytesIO(encode_record(rec))
    assert decode_record(buf) == rec


def test_decode_detects_crc_corruption() -> None:
    rec = Record(offset=1, timestamp_ms=2000, key=b"k", value=b"important-data")
    raw = bytearray(encode_record(rec))
    raw[-1] ^= 0xFF

    with pytest.raises(CorruptRecordError):
        decode_record(io.BytesIO(bytes(raw)))


def test_decode_detects_truncated_record() -> None:
    rec = Record(offset=2, timestamp_ms=3000, key=b"k", value=b"payload")
    raw = encode_record(rec)

    with pytest.raises(CorruptRecordError):
        decode_record(io.BytesIO(raw[:-3]))


def test_segment_append_and_read_from(tmp_path: Path) -> None:
    seg = Segment(tmp_path, base_offset=0, index_interval_bytes=50)
    try:
        pos0 = seg.append(Record(offset=0, timestamp_ms=10, key=b"a", value=b"first"))
        pos1 = seg.append(Record(offset=1, timestamp_ms=20, key=b"b", value=b"second"))
        seg.append(Record(offset=2, timestamp_ms=30, key=b"c", value=b"third"))
        seg.append(Record(offset=3, timestamp_ms=40, key=b"d", value=b"fourth"))

        assert pos0 == 0
        assert pos1 > pos0
        assert seg.index.entry_count >= 2

        got = seg.read_from(start_offset=1, max_records=2)
        assert [r.offset for r in got] == [1, 2]
        assert [r.value for r in got] == [b"second", b"third"]

        # Compare indexed vs full linear scan
        got_no_idx = seg.read_from(start_offset=2, max_records=2, use_index=False)
        got_with_idx = seg.read_from(start_offset=2, max_records=2, use_index=True)
        assert got_no_idx == got_with_idx
    finally:
        seg.close()


def test_partition_log_rotates_segments_and_reads_across_them(tmp_path: Path) -> None:
    log = PartitionLog(tmp_path, max_segment_bytes=90, index_interval_bytes=40)
    try:
        for i in range(8):
            rec = log.append(key=f"k{i}".encode(), value=f"message-{i}".encode())
            assert rec.offset == i

        assert len(log.segments) >= 3
        all_records = log.read(start_offset=0, max_records=20)
        assert [r.offset for r in all_records] == list(range(8))
        assert [r.value for r in all_records] == [f"message-{i}".encode() for i in range(8)]

        sliced = log.read(start_offset=4, max_records=3)
        assert [r.offset for r in sliced] == [4, 5, 6]
    finally:
        log.close()


def test_partition_log_recovers_offsets_and_index_after_restart(tmp_path: Path) -> None:
    log1 = PartitionLog(tmp_path, max_segment_bytes=200, index_interval_bytes=60)
    for i in range(10):
        log1.append(key=b"u", value=f"ev-{i}".encode())
    log1.close()

    log2 = PartitionLog(tmp_path, max_segment_bytes=200, index_interval_bytes=60)
    try:
        assert log2.next_offset == 10
        rec10 = log2.append(key=b"u", value=b"ev-10")
        assert rec10.offset == 10
        assert [r.offset for r in log2.read(7, 10)] == [7, 8, 9, 10]
    finally:
        log2.close()


def test_retention_deletes_oldest_closed_segments(tmp_path: Path) -> None:
    log = PartitionLog(tmp_path, max_segment_bytes=80)
    try:
        for i in range(6):
            log.append(key=b"k", value=f"val-{i}".encode(), timestamp_ms=1000 + i * 100)

        before_segments = len(log.segments)
        assert before_segments >= 2

        # Expire records older than now_ms - max_age_ms (keeping newest active segment)
        deleted = log.enforce_retention(max_age_ms=250, now_ms=1550)
        assert deleted >= 1
        assert len(log.segments) < before_segments
        assert log.earliest_offset > 0
        # Active segment data remains readable
        tail = log.read(0, 10)
        assert len(tail) >= 1
        assert tail[-1].offset == 5
    finally:
        log.close()


def test_truncate_from_removes_divergent_tail(tmp_path: Path) -> None:
    log = PartitionLog(tmp_path, max_segment_bytes=90, index_interval_bytes=30)
    try:
        for i in range(7):
            log.append(key=b"k", value=f"v-{i}".encode())
        assert log.next_offset == 7

        log.truncate_from(3)
        assert log.next_offset == 3
        assert [r.offset for r in log.read(0, 20)] == [0, 1, 2]

        rec3 = log.append(key=b"k", value=b"new-v3")
        assert rec3.offset == 3
        assert [r.value for r in log.read(2, 10)] == [b"v-2", b"new-v3"]
    finally:
        log.close()
