"""Target-side continuation processor with a record-level exactly-once ledger.

Processing is invoked only after a segment's bytes have been checksum-verified
and atomically published. The ledger makes duplicate segment delivery harmless:
a segment is processed at most once, and every logical record key must land
exactly once for the run to verify.
"""

from __future__ import annotations

from typing import Iterable

from .model import Record, sha256_hex


class ExactlyOnceError(RuntimeError):
    pass


class ContinuationProcessor:
    def __init__(self, expected_records: dict[tuple[str, str, int], Record]) -> None:
        self.expected_records = expected_records
        self.segments_processed: set[str] = set()
        self.record_counts: dict[tuple[str, str, int], int] = {}
        self.outputs: dict[str, bytes] = {}
        self.duplicate_segment_calls = 0

    def process_segment(self, segment_id: str, records: Iterable[Record]) -> bytes:
        """Process one published segment. Returns the deterministic result blob."""
        if segment_id in self.segments_processed:
            # Defensive: the store/manifest already dedupes before this point.
            self.duplicate_segment_calls += 1
            return self.outputs[segment_id]

        for rec in records:
            key = rec.key
            if key in self.record_counts:
                raise ExactlyOnceError(
                    f"record {key} processed twice (segment {segment_id})"
                )
            if key not in self.expected_records:
                raise ExactlyOnceError(f"unexpected record {key} from {segment_id}")
            self.record_counts[key] = 1

        result = sha256_hex(
            b"OUT:" + segment_id.encode() + b":" + b"".join(r.payload for r in records)
        ).encode("ascii")
        self.segments_processed.add(segment_id)
        self.outputs[segment_id] = result
        return result

    def account_complete(self) -> bool:
        return set(self.record_counts) == set(self.expected_records) and all(
            c == 1 for c in self.record_counts.values()
        )
