"""Domain model: logical records, segments, tasks and trace events."""

from __future__ import annotations

import hashlib
import itertools
import struct
from dataclasses import dataclass, field
from typing import Any

_id_counter = itertools.count(1)


def new_id(prefix: str) -> str:
    return f"{prefix}-{next(_id_counter):06d}"


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def make_record(job_id: str, task_id: str, seq: int, record_bytes: int) -> "Record":
    """Build one deterministic logical record with a fixed total size."""
    header = f"{job_id}|{task_id}|{seq}|".encode("utf-8")
    record_bytes = max(record_bytes, len(header) + 1)
    fill = hashlib.sha256(header).digest() * ((record_bytes // 32) + 1)
    payload = header + fill[: record_bytes - len(header)]
    return Record(job_id=job_id, task_id=task_id, seq=seq, payload=payload)


@dataclass(frozen=True)
class Record:
    """One logical intermediate result record.

    The ``(job_id, task_id, seq)`` key is the exactly-once oracle: every key
    must be processed by the target continuation exactly once.
    """

    job_id: str
    task_id: str
    seq: int
    payload: bytes

    @property
    def key(self) -> tuple[str, str, int]:
        return (self.job_id, self.task_id, self.seq)

    @property
    def key_string(self) -> str:
        return f"{self.job_id}:{self.task_id}:{self.seq}"


def encode_records(records: list[Record]) -> bytes:
    """Length-framed encoding of a segment's records."""
    out = bytearray()
    for rec in records:
        key = rec.key_string.encode("utf-8")
        out += struct.pack(">H", len(key))
        out += key
        out += struct.pack(">I", len(rec.payload))
        out += rec.payload
    return bytes(out)


def decode_records(data: bytes) -> list[Record]:
    """Inverse of :func:`encode_records`; raises on truncated framing."""
    records: list[Record] = []
    pos = 0
    total = len(data)
    while pos < total:
        if pos + 2 > total:
            raise ValueError("truncated record key length")
        (key_len,) = struct.unpack_from(">H", data, pos)
        pos += 2
        key = data[pos : pos + key_len].decode("utf-8")
        pos += key_len
        if pos + 4 > total:
            raise ValueError("truncated record payload length")
        (payload_len,) = struct.unpack_from(">I", data, pos)
        pos += 4
        payload = data[pos : pos + payload_len]
        if len(payload) != payload_len:
            raise ValueError("truncated record payload")
        pos += payload_len
        job_id, task_id, seq_text = key.split(":")
        records.append(Record(job_id, task_id, int(seq_text), payload))
    return records


@dataclass(frozen=True)
class SegmentSpec:
    """Logical segment: the durable unit handed over to the target."""

    segment_id: str
    job_id: str
    task_id: str
    index: int
    records: list[Record]
    payload: bytes

    @property
    def size(self) -> int:
        return len(self.payload)

    @property
    def sha256(self) -> str:
        return sha256_hex(self.payload)


@dataclass
class TraceEvent:
    at: int
    kind: str
    node: str = ""
    data: dict[str, Any] = field(default_factory=dict)


class Trace:
    """Append-only event log used by the demo and by ordering checks."""

    def __init__(self) -> None:
        self.events: list[TraceEvent] = []

    def add(self, at: int, kind: str, node: str = "", **data: Any) -> None:
        self.events.append(TraceEvent(at=at, kind=kind, node=node, data=data))

    def kinds(self, kind: str) -> list[TraceEvent]:
        return [e for e in self.events if e.kind == kind]

    def render(self, limit: int | None = None) -> str:
        lines = [
            f"[{e.at:7d}ms] {e.kind:<28} {e.node:<10} "
            + " ".join(f"{k}={v}" for k, v in e.data.items() if v is not None)
            for e in self.events
        ]
        if limit is not None:
            lines = lines[-limit:]
        return "\n".join(lines)
