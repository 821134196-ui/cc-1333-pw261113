"""Workload scenarios and deterministic fault plans.

A scenario is shared verbatim by both migration strategies in a comparison run
so that strategy differences are attributable to the protocol, not the input.
"""

from __future__ import annotations

import hashlib
import random
from dataclasses import dataclass, field

from .model import Record, SegmentSpec, encode_records, make_record

JOB_ID = "job-batch-2611"


@dataclass(frozen=True)
class TaskSpec:
    task_id: str
    submit_at_ms: int
    segments: list[SegmentSpec]
    retry_delay_ms: int = 90


@dataclass(frozen=True)
class WriteInterrupt:
    segment_id: str
    attempt: int
    fail_stage: str = "mid_write"   # "mid_write" | "before_publish"
    fail_fraction: float = 0.5
    recovery_delay_ms: int = 120


@dataclass(frozen=True)
class MigrationFault:
    segment_id: str
    attempt: int
    drop_ack: bool = False
    corrupt: bool = False
    dup_transfer: bool = False


@dataclass(frozen=True)
class StaleReceipt:
    at_ms: int | None = None
    delay_after_assign_ms: int | None = None
    epoch: int = 0
    segment_id: str = ""
    note: str = "old-generation commit receipt"


@dataclass
class Scenario:
    name: str
    seed: int
    drain_start_ms: int
    tasks: list[TaskSpec]
    segment_ids: list[str]
    expected_records: dict[tuple[str, str, int], Record]
    write_faults: dict[tuple[str, int], WriteInterrupt] = field(default_factory=dict)
    migration_faults: dict[tuple[str, int], MigrationFault] = field(default_factory=dict)
    stale_receipts: list[StaleReceipt] = field(default_factory=list)

    def segment(self, segment_id: str) -> SegmentSpec:
        for t in self.tasks:
            for s in t.segments:
                if s.segment_id == segment_id:
                    return s
        raise KeyError(segment_id)


class FaultDirector:
    """Answers "what fault fires now" from the deterministic plan."""

    def __init__(self, scenario: Scenario) -> None:
        self.scenario = scenario
        self.write_attempts: dict[str, int] = {}
        self.fired_write: list[WriteInterrupt] = []
        self.fired_migration: list[MigrationFault] = []
        self.fired_stale: list[StaleReceipt] = []

    def begin_write_attempt(self, segment_id: str) -> int:
        n = self.write_attempts.get(segment_id, 0) + 1
        self.write_attempts[segment_id] = n
        return n

    def write_interrupt(self, segment_id: str) -> WriteInterrupt | None:
        attempt = self.write_attempts.get(segment_id, 1)
        fault = self.scenario.write_faults.get((segment_id, attempt))
        if fault is not None:
            self.fired_write.append(fault)
        return fault

    def migration_fault_for(self, segment_id: str, attempt: int) -> MigrationFault | None:
        fault = self.scenario.migration_faults.get((segment_id, attempt))
        if fault is not None:
            self.fired_migration.append(fault)
        return fault

    def mark_stale_fired(self, receipt: StaleReceipt) -> None:
        self.fired_stale.append(receipt)


def _build_segment(
    job_id: str,
    task_id: str,
    index: int,
    target_size: int,
    records_per_segment: int,
    rng: random.Random,
    seq_offset: int = 0,
) -> SegmentSpec:
    seg_id = f"{job_id}:{task_id}:seg{index}"
    overhead_per_record = 40  # framing + key, approximate
    record_bytes = max(
        24, (target_size - records_per_segment * overhead_per_record) // records_per_segment
    )
    records: list[Record] = []
    for seq in range(records_per_segment):
        records.append(
            make_record(job_id, task_id, seq_offset + seq, record_bytes)
        )
    # Deterministic tiny size jitter on a subset would change nothing structural;
    # keep exact sizes so bandwidth math is predictable.
    payload = encode_records(records)
    return SegmentSpec(
        segment_id=seg_id,
        job_id=job_id,
        task_id=task_id,
        index=index,
        records=records,
        payload=payload,
    )


@dataclass(frozen=True)
class ProfileSpec:
    num_tasks: int
    segments_per_task: int
    records_per_segment: int
    submit_early_max_ms: int
    submit_spread_ms: int
    late_count: int
    late_lo_ms: int
    late_hi_ms: int
    seg_kb_lo: int
    seg_kb_hi: int
    drain_start_ms: int
    faults: bool = False


PROFILES: dict[str, ProfileSpec] = {
    "balanced": ProfileSpec(
        num_tasks=14, segments_per_task=1, records_per_segment=48,
        submit_early_max_ms=1400, submit_spread_ms=2600, late_count=2,
        late_lo_ms=2600, late_hi_ms=4200, seg_kb_lo=48, seg_kb_hi=160,
        drain_start_ms=600,
    ),
    "late": ProfileSpec(
        num_tasks=20, segments_per_task=1, records_per_segment=40,
        submit_early_max_ms=2000, submit_spread_ms=5200, late_count=6,
        late_lo_ms=3200, late_hi_ms=9000, seg_kb_lo=32, seg_kb_hi=128,
        drain_start_ms=700,
    ),
    "large": ProfileSpec(
        num_tasks=8, segments_per_task=2, records_per_segment=64,
        submit_early_max_ms=1600, submit_spread_ms=3000, late_count=2,
        late_lo_ms=3000, late_hi_ms=5200, seg_kb_lo=256, seg_kb_hi=1400,
        drain_start_ms=800,
    ),
    "faulty": ProfileSpec(
        num_tasks=12, segments_per_task=1, records_per_segment=48,
        submit_early_max_ms=1500, submit_spread_ms=2800, late_count=3,
        late_lo_ms=2800, late_hi_ms=4600, seg_kb_lo=48, seg_kb_hi=180,
        drain_start_ms=600, faults=True,
    ),
    # Large batch, fat segments, no long late tail: the post-seal transfer wave
    # is the dominant cost, which is where the two strategies diverge most.
    "bulk": ProfileSpec(
        num_tasks=10, segments_per_task=2, records_per_segment=96,
        submit_early_max_ms=1200, submit_spread_ms=1200, late_count=0,
        late_lo_ms=1200, late_hi_ms=1200, seg_kb_lo=512, seg_kb_hi=2048,
        drain_start_ms=500,
    ),
}


def _stable_profile_seed(profile: str) -> int:
    return int(hashlib.sha256(profile.encode("utf-8")).hexdigest()[:8], 16)


def build_scenario(profile: str, seed: int = 1) -> Scenario:
    if profile not in PROFILES:
        raise KeyError(f"unknown profile {profile!r}; choose from {sorted(PROFILES)}")
    spec = PROFILES[profile]
    rng = random.Random(seed * 7919 + _stable_profile_seed(profile) % 100000)

    tasks: list[TaskSpec] = []
    segment_ids: list[str] = []
    expected: dict[tuple[str, str, int], Record] = {}

    late_task_indexes = set(
        rng.sample(range(spec.num_tasks), min(spec.late_count, spec.num_tasks))
    )

    for i in range(spec.num_tasks):
        task_id = f"t{i:02d}"
        if i in late_task_indexes:
            submit_at = rng.randint(spec.late_lo_ms, spec.late_hi_ms)
        else:
            submit_at = rng.randint(0, spec.submit_early_max_ms)
        segs: list[SegmentSpec] = []
        for k in range(spec.segments_per_task):
            target_kb = rng.randint(spec.seg_kb_lo, spec.seg_kb_hi)
            seg = _build_segment(
                JOB_ID, task_id, k, target_kb * 1024, spec.records_per_segment, rng,
                seq_offset=k * spec.records_per_segment,
            )
            segs.append(seg)
            segment_ids.append(seg.segment_id)
            for rec in seg.records:
                expected[rec.key] = rec
        tasks.append(TaskSpec(task_id=task_id, submit_at_ms=submit_at, segments=segs))

    write_faults: dict[tuple[str, int], WriteInterrupt] = {}
    migration_faults: dict[tuple[str, int], MigrationFault] = {}
    stale: list[StaleReceipt] = []

    if spec.faults:
        # Three interrupted writes (one killed just before atomic publish).
        wf_segs = rng.sample(segment_ids, min(3, len(segment_ids)))
        for j, sid in enumerate(wf_segs):
            stage = "before_publish" if j == 0 else "mid_write"
            write_faults[(sid, 1)] = WriteInterrupt(
                segment_id=sid, attempt=1, fail_stage=stage,
                fail_fraction=rng.choice([0.35, 0.6, 0.8]),
                recovery_delay_ms=120,
            )
        # Two ack losses (controller timeout -> retry), two corrupt transfers
        # (target checksum reject -> retry), one duplicated transfer delivery.
        mf_segs = rng.sample(segment_ids, min(5, len(segment_ids)))
        if len(mf_segs) >= 1:
            migration_faults[(mf_segs[0], 1)] = MigrationFault(
                mf_segs[0], 1, drop_ack=True
            )
        if len(mf_segs) >= 2:
            migration_faults[(mf_segs[1], 1)] = MigrationFault(
                mf_segs[1], 1, drop_ack=True
            )
        if len(mf_segs) >= 3:
            migration_faults[(mf_segs[2], 1)] = MigrationFault(
                mf_segs[2], 1, corrupt=True
            )
        if len(mf_segs) >= 4:
            migration_faults[(mf_segs[3], 1)] = MigrationFault(
                mf_segs[3], 1, corrupt=True
            )
        if len(mf_segs) >= 5:
            migration_faults[(mf_segs[4], 1)] = MigrationFault(
                mf_segs[4], 1, dup_transfer=True
            )
        # Old-generation receipts replayed after the target already holds tasks.
        for j in range(3):
            sid = segment_ids[rng.randrange(len(segment_ids))]
            stale.append(
                StaleReceipt(
                    delay_after_assign_ms=250 + 450 * j,
                    epoch=0,
                    segment_id=sid,
                    note=f"epoch-0 replay #{j+1}",
                )
            )

    return Scenario(
        name=f"{profile}-seed{seed}",
        seed=seed,
        drain_start_ms=spec.drain_start_ms,
        tasks=tasks,
        segment_ids=segment_ids,
        expected_records=expected,
        write_faults=write_faults,
        migration_faults=migration_faults,
        stale_receipts=stale,
    )


def build_correctness_scenario() -> Scenario:
    """Hand-crafted scenario that exercises every required failure mode."""
    rng = random.Random(26111333)
    num_tasks = 10
    tasks: list[TaskSpec] = []
    segment_ids: list[str] = []
    expected: dict[tuple[str, str, int], Record] = {}

    # Submit schedule: some before drain, several early after drain, and two
    # very late tasks that land well after pointwise has started taking over.
    submit_times = [0, 120, 260, 420, 650, 900, 1250, 1700, 2600, 3400]
    for i in range(num_tasks):
        task_id = f"t{i:02d}"
        segs = []
        for k in range(2 if i in (2, 7) else 1):
            target_kb = rng.randint(64, 220)
            seg = _build_segment(
                JOB_ID, task_id, k, target_kb * 1024, 40, rng,
                seq_offset=k * 40,
            )
            segs.append(seg)
            segment_ids.append(seg.segment_id)
            for rec in seg.records:
                expected[rec.key] = rec
        tasks.append(
            TaskSpec(task_id=task_id, submit_at_ms=submit_times[i], segments=segs)
        )

    by_id = {sid: sid for sid in segment_ids}
    # Pick stable segment ids for the injected faults.
    interrupted_mid = segment_ids[1]
    interrupted_prepublish = segment_ids[4]
    ack_drop_seg = segment_ids[6]
    corrupt_seg = segment_ids[8]
    dup_seg = segment_ids[10] if len(segment_ids) > 10 else segment_ids[0]
    stale_targets = [segment_ids[0], segment_ids[3], segment_ids[6]]

    write_faults = {
        (interrupted_mid, 1): WriteInterrupt(
            interrupted_mid, 1, fail_stage="mid_write", fail_fraction=0.55,
            recovery_delay_ms=100,
        ),
        (interrupted_prepublish, 1): WriteInterrupt(
            interrupted_prepublish, 1, fail_stage="before_publish",
            fail_fraction=1.0, recovery_delay_ms=100,
        ),
        # A second interruption on the retry of the first segment: proves the
        # writer keeps retrying until a complete publish.
        (interrupted_mid, 2): WriteInterrupt(
            interrupted_mid, 2, fail_stage="mid_write", fail_fraction=0.3,
            recovery_delay_ms=80,
        ),
    }
    migration_faults = {
        (ack_drop_seg, 1): MigrationFault(ack_drop_seg, 1, drop_ack=True),
        (corrupt_seg, 1): MigrationFault(corrupt_seg, 1, corrupt=True),
        (dup_seg, 1): MigrationFault(dup_seg, 1, dup_transfer=True),
    }
    stale_receipts = [
        StaleReceipt(
            delay_after_assign_ms=200 + 300 * j,
            epoch=0,
            segment_id=sid,
            note=f"old source receipt {j+1}",
        )
        for j, sid in enumerate(stale_targets)
    ]

    return Scenario(
        name="correctness-all-faults",
        seed=2611,
        drain_start_ms=600,
        tasks=tasks,
        segment_ids=segment_ids,
        expected_records=expected,
        write_faults=write_faults,
        migration_faults=migration_faults,
        stale_receipts=stale_receipts,
    )
