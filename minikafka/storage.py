"""Append-only binary log segments, sparse offset index, retention, and partition logs."""

from __future__ import annotations

import bisect
import os
import struct
import threading
import time
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO

MAGIC_BYTE = 0x01

# Binary record header (big-endian, 29 bytes total):
#   Magic (1B uint8) | CRC32 (4B uint32) | Offset (8B uint64) |
#   Timestamp_ms (8B uint64) | Key Len (4B int32) | Value Len (4B int32)
HEADER_FORMAT = ">B I Q Q i i"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)
BODY_META_FORMAT = ">Q Q i i"
BODY_META_SIZE = struct.calcsize(BODY_META_FORMAT)

# Sparse index entry (big-endian, 8 bytes total):
#   Relative Offset (4B uint32) | File Position (4B uint32)
INDEX_ENTRY_FORMAT = ">I I"
INDEX_ENTRY_SIZE = struct.calcsize(INDEX_ENTRY_FORMAT)
MAX_KEY_BYTES = 1024 * 1024
MAX_VALUE_BYTES = 16 * 1024 * 1024


class CorruptRecordError(Exception):
    """Raised when a log record fails magic-byte, length, or CRC32 validation."""


@dataclass(frozen=True)
class Record:
    """A single immutable commit-log record."""

    offset: int
    timestamp_ms: int
    key: bytes
    value: bytes


def segment_filename(base_offset: int, ext: str = "log") -> str:
    """Return the 20-digit zero-padded segment filename (.log or .index)."""
    return f"{base_offset:020d}.{ext}"


def encode_record(record: Record) -> bytes:
    """Serialize a Record into framed binary bytes with a CRC32 checksum."""
    if len(record.key) > MAX_KEY_BYTES or len(record.value) > MAX_VALUE_BYTES:
        raise ValueError("Record key or value exceeds the configured size limit")
    payload = (
        struct.pack(
            BODY_META_FORMAT,
            record.offset,
            record.timestamp_ms,
            len(record.key),
            len(record.value),
        )
        + record.key
        + record.value
    )
    crc = zlib.crc32(payload) & 0xFFFFFFFF
    return struct.pack(">B I", MAGIC_BYTE, crc) + payload


def decode_record(file_obj: BinaryIO) -> Record | None:
    """Read and validate one framed Record from an open binary file.

    Returns None at clean EOF; raises CorruptRecordError on partial/invalid data.
    """
    header_bytes = file_obj.read(HEADER_SIZE)
    if not header_bytes:
        return None
    if len(header_bytes) < HEADER_SIZE:
        raise CorruptRecordError("Truncated record header")

    magic, expected_crc, offset, timestamp_ms, key_len, value_len = struct.unpack(
        HEADER_FORMAT, header_bytes
    )
    if magic != MAGIC_BYTE:
        raise CorruptRecordError(f"Invalid magic byte: {magic:#x}")
    if key_len < 0 or value_len < 0:
        raise CorruptRecordError("Negative key/value length")
    if key_len > MAX_KEY_BYTES or value_len > MAX_VALUE_BYTES:
        raise CorruptRecordError("Record key/value length exceeds the supported limit")

    body_len = key_len + value_len
    body_bytes = file_obj.read(body_len)
    if len(body_bytes) < body_len:
        raise CorruptRecordError("Truncated record payload")

    crc_input = header_bytes[5:] + body_bytes  # Everything after Magic (1B) + CRC32 (4B)
    actual_crc = zlib.crc32(crc_input) & 0xFFFFFFFF
    if actual_crc != expected_crc:
        raise CorruptRecordError(
            f"CRC mismatch at offset {offset}: expected {expected_crc:#x}, got {actual_crc:#x}"
        )

    key = body_bytes[:key_len]
    value = body_bytes[key_len:]
    return Record(offset=offset, timestamp_ms=timestamp_ms, key=key, value=value)


class SparseIndex:
    """Compact on-disk + in-memory sparse index mapping relative_offset -> byte position."""

    def __init__(
        self,
        path: Path,
        base_offset: int,
        interval_bytes: int = 4096,
    ) -> None:
        self.path = Path(path)
        self.base_offset = base_offset
        self.interval_bytes = interval_bytes
        self._rel_offsets: list[int] = []
        self._positions: list[int] = []
        self._last_indexed_pos: int | None = None
        self._load()
        self._file = open(self.path, "ab+")

    def _load(self) -> None:
        if not self.path.exists():
            return
        with open(self.path, "rb") as f:
            while True:
                chunk = f.read(INDEX_ENTRY_SIZE)
                if not chunk:
                    break
                if len(chunk) < INDEX_ENTRY_SIZE:
                    break
                rel_offset, pos = struct.unpack(INDEX_ENTRY_FORMAT, chunk)
                self._rel_offsets.append(rel_offset)
                self._positions.append(pos)
                self._last_indexed_pos = pos

    def maybe_append(self, offset: int, file_pos: int) -> bool:
        """Append an index entry if enough bytes were written since the last entry."""
        if (
            self._last_indexed_pos is not None
            and (file_pos - self._last_indexed_pos) < self.interval_bytes
        ):
            return False

        rel_offset = offset - self.base_offset
        if rel_offset < 0:
            return False

        entry = struct.pack(INDEX_ENTRY_FORMAT, rel_offset, file_pos)
        self._file.write(entry)
        self._file.flush()
        self._rel_offsets.append(rel_offset)
        self._positions.append(file_pos)
        self._last_indexed_pos = file_pos
        return True

    def lookup(self, target_offset: int) -> int:
        """Return the closest indexed file byte position <= target_offset."""
        if not self._rel_offsets:
            return 0
        rel_target = max(0, target_offset - self.base_offset)
        idx = bisect.bisect_right(self._rel_offsets, rel_target) - 1
        if idx < 0:
            return 0
        return self._positions[idx]

    def rewrite(self, entries: list[tuple[int, int]]) -> None:
        """Replace index contents cleanly (used after log truncation)."""
        self.close()
        with open(self.path, "wb") as f:
            for rel_offset, pos in entries:
                f.write(struct.pack(INDEX_ENTRY_FORMAT, rel_offset, pos))
            f.flush()
        self._rel_offsets = [e[0] for e in entries]
        self._positions = [e[1] for e in entries]
        self._last_indexed_pos = entries[-1][1] if entries else None
        self._file = open(self.path, "ab+")

    @property
    def entry_count(self) -> int:
        return len(self._rel_offsets)

    def close(self) -> None:
        if not self._file.closed:
            self._file.flush()
            self._file.close()


class Segment:
    """A single append-only .log file paired with a .index sparse offset index."""

    def __init__(
        self,
        directory: Path,
        base_offset: int,
        index_interval_bytes: int = 4096,
    ) -> None:
        self.directory = Path(directory)
        self.base_offset = base_offset
        self.path = self.directory / segment_filename(base_offset, "log")
        self.index_path = self.directory / segment_filename(base_offset, "index")
        self._file = open(self.path, "ab+")
        self._size_bytes = self.path.stat().st_size
        self.index = SparseIndex(
            self.index_path,
            base_offset=base_offset,
            interval_bytes=index_interval_bytes,
        )
        self.max_timestamp_ms: int = 0
        self.last_offset: int | None = None
        self._scan_tail_metadata()

    def _scan_tail_metadata(self) -> None:
        if self._size_bytes == 0:
            return
        with open(self.path, "rb") as f:
            while True:
                rec = decode_record(f)
                if rec is None:
                    break
                self.last_offset = rec.offset
                if rec.timestamp_ms > self.max_timestamp_ms:
                    self.max_timestamp_ms = rec.timestamp_ms

    @property
    def size_bytes(self) -> int:
        return self._size_bytes

    def append(self, record: Record) -> int:
        """Append a Record to the end of this segment and update the sparse index."""
        encoded = encode_record(record)
        start_pos = self._size_bytes
        self._file.write(encoded)
        self._file.flush()
        # A successful append is intended to survive a process or machine crash.
        # Group commit can improve throughput later, once this guarantee is tested.
        os.fsync(self._file.fileno())
        self._size_bytes += len(encoded)
        self.last_offset = record.offset
        if record.timestamp_ms > self.max_timestamp_ms:
            self.max_timestamp_ms = record.timestamp_ms
        self.index.maybe_append(record.offset, start_pos)
        return start_pos

    def read_from(
        self,
        start_offset: int,
        max_records: int,
        use_index: bool = True,
        max_offset: int | None = None,
    ) -> list[Record]:
        """Read up to max_records with offset >= start_offset (and <= max_offset if given)."""
        if max_records <= 0 or self._size_bytes == 0:
            return []

        seek_pos = self.index.lookup(start_offset) if use_index else 0
        results: list[Record] = []
        with open(self.path, "rb") as f:
            f.seek(seek_pos)
            while len(results) < max_records:
                rec = decode_record(f)
                if rec is None:
                    break
                if max_offset is not None and rec.offset > max_offset:
                    break
                if rec.offset >= start_offset:
                    results.append(rec)
        return results

    def truncate_to(self, keep_below_offset: int) -> None:
        """Truncate all records with offset >= keep_below_offset from this segment."""
        self.close()
        keep_bytes = 0
        new_index_entries: list[tuple[int, int]] = []
        last_indexed_pos: int | None = None
        new_last_offset: int | None = None
        new_max_ts = 0

        with open(self.path, "rb") as f:
            while True:
                pos = f.tell()
                rec = decode_record(f)
                if rec is None or rec.offset >= keep_below_offset:
                    break
                keep_bytes = f.tell()
                new_last_offset = rec.offset
                if rec.timestamp_ms > new_max_ts:
                    new_max_ts = rec.timestamp_ms
                if (
                    last_indexed_pos is None
                    or (pos - last_indexed_pos) >= self.index.interval_bytes
                ):
                    new_index_entries.append((rec.offset - self.base_offset, pos))
                    last_indexed_pos = pos

        with open(self.path, "r+b") as f:
            f.truncate(keep_bytes)
            f.flush()

        self._size_bytes = keep_bytes
        self.last_offset = new_last_offset
        self.max_timestamp_ms = new_max_ts
        self._file = open(self.path, "ab+")
        self.index.rewrite(new_index_entries)

    def close(self) -> None:
        self.index.close()
        if not self._file.closed:
            self._file.flush()
            self._file.close()

    def delete_files(self) -> None:
        """Close handles and delete both .log and .index files from disk."""
        self.close()
        if self.path.exists():
            self.path.unlink()
        if self.index_path.exists():
            self.index_path.unlink()


class PartitionLog:
    """Thread-safe manager for rolling Segments in one topic-partition directory."""

    def __init__(
        self,
        directory: str | Path,
        max_segment_bytes: int = 1024 * 1024,
        index_interval_bytes: int = 4096,
    ) -> None:
        if max_segment_bytes <= 0:
            raise ValueError("max_segment_bytes must be positive")
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.max_segment_bytes = max_segment_bytes
        self.index_interval_bytes = index_interval_bytes
        self._lock = threading.RLock()
        self._segments: list[Segment] = []
        self.next_offset = 0
        self._load_existing_segments()

    def _load_existing_segments(self) -> None:
        log_files = sorted(self.directory.glob("*.log"), key=lambda p: int(p.stem))
        if not log_files:
            self._segments.append(
                Segment(
                    self.directory,
                    base_offset=0,
                    index_interval_bytes=self.index_interval_bytes,
                )
            )
            self.next_offset = 0
            return

        for log_file in log_files:
            base_offset = int(log_file.stem)
            self._segments.append(
                Segment(
                    self.directory,
                    base_offset=base_offset,
                    index_interval_bytes=self.index_interval_bytes,
                )
            )

        last_seg = self._segments[-1]
        if last_seg.last_offset is not None:
            self.next_offset = last_seg.last_offset + 1
        else:
            self.next_offset = last_seg.base_offset

    @property
    def active_segment(self) -> Segment:
        return self._segments[-1]

    @property
    def segments(self) -> list[Segment]:
        with self._lock:
            return list(self._segments)

    @property
    def earliest_offset(self) -> int:
        with self._lock:
            return self._segments[0].base_offset if self._segments else 0

    def append(self, key: bytes, value: bytes, timestamp_ms: int | None = None) -> Record:
        """Assign the next sequential offset, rotate segment if full, and append."""
        with self._lock:
            ts = timestamp_ms if timestamp_ms is not None else int(time.time() * 1000)
            record = Record(offset=self.next_offset, timestamp_ms=ts, key=key, value=value)
            self._append_record_locked(record)
            return record

    def append_replicated(self, record: Record) -> None:
        """Append a pre-assigned Record (from Leader) in strict offset order."""
        with self._lock:
            if record.offset < self.next_offset:
                return  # Already replicated
            if record.offset > self.next_offset:
                raise ValueError(
                    f"Out-of-order replication: expected {self.next_offset}, got {record.offset}"
                )
            self._append_record_locked(record)

    def _append_record_locked(self, record: Record) -> None:
        if self.active_segment.size_bytes >= self.max_segment_bytes:
            self.active_segment.close()
            self._segments.append(
                Segment(
                    self.directory,
                    base_offset=record.offset,
                    index_interval_bytes=self.index_interval_bytes,
                )
            )
        self.active_segment.append(record)
        self.next_offset = record.offset + 1

    def read(
        self,
        start_offset: int,
        max_records: int = 100,
        use_index: bool = True,
        max_offset: int | None = None,
    ) -> list[Record]:
        """Read up to max_records across segments starting from start_offset."""
        if start_offset < 0:
            raise ValueError("start_offset must be non-negative")
        if max_records <= 0:
            return []

        with self._lock:
            if not self._segments:
                return []

            start_idx = 0
            for i, seg in enumerate(self._segments):
                if seg.base_offset <= start_offset:
                    start_idx = i
                else:
                    break

            collected: list[Record] = []
            cursor = start_offset
            for seg in self._segments[start_idx:]:
                remaining = max_records - len(collected)
                if remaining <= 0:
                    break
                if max_offset is not None and cursor > max_offset:
                    break
                batch = seg.read_from(
                    cursor,
                    remaining,
                    use_index=use_index,
                    max_offset=max_offset,
                )
                if batch:
                    collected.extend(batch)
                    cursor = batch[-1].offset + 1

            return collected

    def truncate_from(self, offset: int) -> None:
        """Remove all records with offset >= offset (used for follower divergence recovery)."""
        with self._lock:
            if offset >= self.next_offset:
                return
            kept: list[Segment] = []
            for seg in self._segments:
                if seg.base_offset >= offset and len(kept) > 0:
                    seg.delete_files()
                else:
                    kept.append(seg)
            self._segments = kept
            last_seg = self._segments[-1]
            last_seg.truncate_to(offset)
            self.next_offset = offset

    def enforce_retention(
        self,
        max_age_ms: int | None = None,
        max_bytes: int | None = None,
        now_ms: int | None = None,
    ) -> int:
        """Delete oldest closed segments exceeding age or total byte budget."""
        with self._lock:
            deleted = 0
            now = now_ms if now_ms is not None else int(time.time() * 1000)

            # Never delete the active (last) segment.
            if max_age_ms is not None:
                while len(self._segments) > 1:
                    oldest = self._segments[0]
                    if oldest.max_timestamp_ms > 0 and (now - oldest.max_timestamp_ms) > max_age_ms:
                        self._segments.pop(0)
                        oldest.delete_files()
                        deleted += 1
                    else:
                        break

            if max_bytes is not None:
                total_bytes = sum(s.size_bytes for s in self._segments)
                while len(self._segments) > 1 and total_bytes > max_bytes:
                    oldest = self._segments.pop(0)
                    total_bytes -= oldest.size_bytes
                    oldest.delete_files()
                    deleted += 1

            return deleted

    def close(self) -> None:
        with self._lock:
            for seg in self._segments:
                seg.close()
