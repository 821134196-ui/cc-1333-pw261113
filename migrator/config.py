"""Simulation run configuration (all timings in virtual milliseconds)."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass
class RunConfig:
    seed: int = 1
    strategy_name: str = "pointwise"  # "pointwise" | "barrier"
    epoch: int = 1                     # fencing generation of this decommission

    # --- protocol timing -------------------------------------------------
    poll_interval_ms: int = 120
    ack_timeout_floor_ms: int = 500
    ack_timeout_slack_ms: int = 250
    retry_backoff_ms: int = 25
    seal_grace_ms: int = 60
    max_inflight: int = 4
    max_attempts: int = 16

    # --- network / node speeds (bytes per virtual millisecond) ------------
    msg_latency_ms: int = 4
    msg_jitter_ms: int = 3
    source_write_bw: int = 16_000   # ~16 MiB/s
    source_read_bw: int = 32_000    # ~32 MiB/s
    target_write_bw: int = 16_000    # ~16 MiB/s
    link_bw: int = 6_000            # ~6 MiB/s migration link bottleneck
    target_compute_bw: int = 4_000   # ~4 MiB/s continuation compute throughput
    compute_concurrency: int = 4     # parallel continuation workers on target

    # --- probabilistic network faults (seeded; deterministic plans are
    #     used by the scenario fault director on top of these) ------------
    msg_drop_prob: float = 0.0
    msg_duplicate_prob: float = 0.0

    # --- run control ------------------------------------------------------
    horizon_ms: int = 120_000
    workdir: str | None = None   # if set, caller owns the directory
    cleanup: bool = True         # remove auto-created workdir after the run
    keep_dir: bool = False       # keep auto-created workdir and print it

    def ack_timeout_for(self, size: int) -> int:
        """Adaptive deadline: cover read + transfer + target write + RTT."""
        transfer = (size + self.link_bw - 1) // self.link_bw
        target_write = (size + self.target_write_bw - 1) // self.target_write_bw
        source_read = (size + self.source_read_bw - 1) // self.source_read_bw
        return (
            self.ack_timeout_floor_ms
            + transfer
            + target_write
            + source_read
            + 4 * self.msg_latency_ms
            + self.ack_timeout_slack_ms
        )

    def as_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)
