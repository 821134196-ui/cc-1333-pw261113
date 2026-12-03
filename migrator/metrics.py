"""Metrics counters and time-series sampling for space/time comparison."""

from __future__ import annotations

from collections import Counter
from typing import Any

from .store import SegmentStore

# Sample tuple indices
T = 0
SRC_FINAL = 1
SRC_WRITING = 2
SRC_ORPHAN = 3
TGT_STAGING = 4
TGT_FINAL = 5
TGT_OUTPUT = 6
TEMP_TOTAL = 7
FOOTPRINT = 8


class Metrics:
    def __init__(self) -> None:
        self.c: Counter[str] = Counter()
        self.timings: dict[str, int] = {}
        self.samples: list[tuple[int, int, int, int, int, int, int, int, int]] = []

    def inc(self, key: str, n: int = 1) -> None:
        self.c[key] += n

    def set_timing(self, key: str, value: int | None) -> None:
        if value is not None:
            self.timings[key] = int(value)

    def sample(self, now_ms: int, source: SegmentStore, target: SegmentStore) -> None:
        s = source.snapshot()
        t = target.snapshot()
        temp_total = s["writing"] + s["orphan"] + t["staging"]
        footprint = sum(s.values()) + sum(t.values())
        self.samples.append(
            (
                int(now_ms),
                s["final"],
                s["writing"],
                s["orphan"],
                t["staging"],
                t["final"],
                t["output"],
                temp_total,
                footprint,
            )
        )

    def peak(self, index: int) -> int:
        return max((row[index] for row in self.samples), default=0)

    def summary(self) -> dict[str, Any]:
        c = self.c
        return {
            # --- space (bytes) ------------------------------------------------
            "peak_temp_bytes": self.peak(TEMP_TOTAL),
            "peak_footprint_bytes": self.peak(FOOTPRINT),
            "peak_source_occupancy_bytes": max(
                (r[SRC_FINAL] + r[SRC_WRITING] + r[SRC_ORPHAN] for r in self.samples),
                default=0,
            ),
            "peak_target_occupancy_bytes": max(
                (r[TGT_STAGING] + r[TGT_FINAL] + r[TGT_OUTPUT] for r in self.samples),
                default=0,
            ),
            "peak_source_final_bytes": self.peak(SRC_FINAL),
            "peak_target_staging_bytes": self.peak(TGT_STAGING),
            "peak_orphan_bytes": self.peak(SRC_ORPHAN),
            # --- time (virtual ms, absolute clock) ----------------------------
            **{k: v for k, v in self.timings.items()},
            # --- counters ------------------------------------------------------
            "tasks_submitted": c["tasks_submitted"],
            "tasks_done": c["tasks_done"],
            "task_retries": c["task_retries"],
            "write_interrupted": c["write_interrupted"],
            "orphans_swept": c["orphans_swept"],
            "segments_persisted": c["segments_persisted"],
            "manifest_seen": c["manifest_seen"],
            "assignments": c["assignments"],
            "transfer_attempts": c["transfer_attempts"],
            "bytes_transferred": c["bytes_transferred"],
            "timeouts": c["timeouts"],
            "retries": c["retries"],
            "nacks": c["nacks"],
            "acks": c["acks"],
            "duplicate_acks": c["duplicate_acks"],
            "duplicate_assignments": c["duplicate_assignments"],
            "duplicate_transfer_data": c["duplicate_transfer_data"],
            "duplicate_ingest": c["duplicate_ingest"],
            "duplicate_receipts": c["duplicate_receipts"],
            "corrupt_transfers": c["corrupt_transfers"],
            "checksum_failures": c["checksum_failures"],
            "stale_epoch_receipts": c["stale_epoch_receipts"],
            "advisory_receipts": c["advisory_receipts"],
            "reclaims": c["reclaims"],
            "bus_sent": c["bus_sent"],
            "bus_dropped": c["bus_dropped"],
            "bus_duplicated": c["bus_duplicated"],
            "events_processed": c["events_processed"],
        }
