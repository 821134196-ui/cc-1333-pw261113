"""Post-run invariant verification.

These checks are the acceptance criteria for the migration design:

* every planned logical record is processed by the target exactly once;
* every planned segment is published on the target with the right hash and
  every source segment / temp orphan is reclaimed;
* no segment is ever assigned before it is persisted, and assignments carry
  the spec hash;
* reclamation happens strictly after the target ACK;
* every injected stale receipt is fenced by epoch;
* space accounting never goes negative.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass
class Check:
    name: str
    ok: bool
    detail: str = ""

    def __bool__(self) -> bool:
        return self.ok


def verify_run(result) -> list[Check]:
    sc = result.scenario
    metrics = result.metrics
    processor = result.processor
    checks: list[Check] = []

    def add(name: str, ok: bool, detail: str = "") -> None:
        checks.append(Check(name, bool(ok), detail))

    # 1. The run reached the reclamation completion / node-free state.
    add(
        "run-completed-node-freed",
        result.completed and result.controller.freed,
        f"clock={result.sim_now}ms events={metrics.c.get('events_processed', 0)} "
        f"pending_events={result.pending_events}",
    )

    # 2. Record-level exactly-once accounting.
    expected_keys = set(sc.expected_records)
    actual_keys = set(processor.record_counts)
    duplicate_records = [k for k, n in processor.record_counts.items() if n != 1]
    add(
        "records-processed-exactly-once",
        actual_keys == expected_keys and not duplicate_records
        and processor.duplicate_segment_calls == 0,
        f"records={len(actual_keys)}/{len(expected_keys)} "
        f"bad_counts={duplicate_records[:3]} duplicate_segment_calls="
        f"{processor.duplicate_segment_calls}",
    )

    # 3. Segment-level processing set.
    processed = set(processor.segments_processed)
    planned = set(sc.segment_ids)
    add(
        "all-segments-processed-once",
        processed == planned,
        f"processed={len(processed)} planned={len(planned)} "
        f"missing={sorted(planned - processed)[:3]} extra={sorted(processed - planned)[:3]}",
    )

    # 4. Target manifest contains exactly the planned segments with right hashes.
    tgt_manifest = result.target_store.manifest()
    hash_bad = [
        sid for sid, entry in tgt_manifest.items()
        if entry["sha256"] != sc.segment(sid).sha256
    ]
    add(
        "target-manifest-complete-and-verified",
        set(tgt_manifest) == planned and not hash_bad,
        f"entries={len(tgt_manifest)} hash_mismatch={hash_bad[:3]}",
    )

    # 5. Source is fully reclaimed: manifest empty and no files left.
    src_manifest = result.source_store.manifest()
    leftover_seg = [p.name for p in result.source_store.seg_dir.glob("*") if p.is_file()]
    leftover_tmp = [p.name for p in result.source_store.tmp_dir.glob("*") if p.is_file()]
    add(
        "source-fully-reclaimed",
        not src_manifest and not leftover_seg and not leftover_tmp,
        f"manifest={list(src_manifest)[:3]} segments={leftover_seg[:3]} tmp={leftover_tmp[:3]}",
    )

    # 6. Every assignment matches the immutable spec hash and every segment
    #    was assigned at least once.
    bad_assign = [
        a for a in result.controller.assign_log
        if a["sha256"] != sc.segment(a["segment_id"]).sha256
    ]
    assigned = {a["segment_id"] for a in result.controller.assign_log}
    add(
        "assignments-use-persisted-content-hash",
        not bad_assign and assigned == planned,
        f"assignments={len(result.controller.assign_log)} bad_hash={len(bad_assign)} "
        f"unassigned={sorted(planned - assigned)[:3]}",
    )

    # 7. Persist-before-assign ordering from the trace.
    persist_at: dict[str, int] = {}
    for ev in result.trace.events:
        if ev.kind == "SEGMENT_PERSISTED":
            persist_at.setdefault(ev.data["segment_id"], ev.at)
    first_assign_at: dict[str, int] = {}
    for a in result.controller.assign_log:
        first_assign_at.setdefault(a["segment_id"], a["at"])
    order_violations = [
        sid for sid in planned
        if sid not in persist_at or sid not in first_assign_at
        or first_assign_at[sid] < persist_at[sid]
    ]
    add(
        "no-segment-migrated-before-persistence",
        not order_violations,
        f"violations={order_violations[:3]}",
    )

    # 8. Reclamation happens after the target ACK for each segment.
    ack_at: dict[str, int] = {}
    for ev in result.trace.events:
        if ev.kind == "MIGRATION_ACKED":
            ack_at.setdefault(ev.data["segment_id"], ev.at)
    reclaim_at: dict[str, int] = {}
    for ev in result.trace.events:
        if ev.kind == "SEGMENT_RECLAIMED_SOURCE":
            reclaim_at.setdefault(ev.data["segment_id"], ev.at)
    reclaim_order_bad = [
        sid for sid in planned
        if sid not in ack_at or sid not in reclaim_at or reclaim_at[sid] <= ack_at[sid]
    ]
    add(
        "reclaim-after-ack",
        not reclaim_order_bad and len(reclaim_at) == len(planned),
        f"violations={reclaim_order_bad[:3]} reclaimed={len(reclaim_at)}/{len(planned)}",
    )

    # 9. Injected faults actually fired and were absorbed.
    if sc.write_faults:
        interrupted_segments = {
            ev.data["segment_id"] for ev in result.trace.events
            if ev.kind == "WRITE_INTERRUPTED"
        }
        planned_fault_segments = {sid for (sid, _a) in sc.write_faults}
        add(
            "interrupted-writes-injected-and-recovered",
            metrics.c["write_interrupted"] >= len(sc.write_faults)
            and planned_fault_segments <= interrupted_segments
            and metrics.c["orphans_swept"] >= 1
            and metrics.c["tasks_done"] == len(sc.tasks),
            f"interrupted={metrics.c['write_interrupted']} "
            f"sweeps={metrics.c['orphans_swept']} tasks_done={metrics.c['tasks_done']}/{len(sc.tasks)}",
        )

    if sc.migration_faults:
        retry_activity = (
            metrics.c["retries"]
            + metrics.c["duplicate_assignments"]
            + metrics.c["duplicate_ingest"]
            + metrics.c["duplicate_transfer_data"]
        )
        add(
            "migration-retries-absorbed-idempotently",
            retry_activity >= 1 and processor.account_complete(),
            f"retries={metrics.c['retries']} timeouts={metrics.c['timeouts']} "
            f"nacks={metrics.c['nacks']} corrupt={metrics.c['corrupt_transfers']} "
            f"dup_assign={metrics.c['duplicate_assignments']} "
            f"dup_ingest={metrics.c['duplicate_ingest']}",
        )

    stale_expected = len(sc.stale_receipts)
    if stale_expected:
        add(
            "stale-receipts-fenced-by-epoch",
            metrics.c["stale_epoch_receipts"] >= stale_expected,
            f"fenced={metrics.c['stale_epoch_receipts']} injected={stale_expected}",
        )

    # 10. Accounting non-negative and peak samples exist.
    s = result.source_store.snapshot()
    t = result.target_store.snapshot()
    nonneg = all(v >= 0 for v in s.values()) and all(v >= 0 for v in t.values())
    add(
        "space-accounting-consistent",
        nonneg and len(metrics.samples) > 0,
        f"source={s} target={t} samples={len(metrics.samples)}",
    )

    # 11. Headline timing exists and is positive.
    ttf = metrics.timings.get("time_to_free_ms", 0)
    add(
        "node-free-time-measured",
        ttf > 0 and ttf >= sc.drain_start_ms,
        f"time_to_free_ms={ttf} drain_start={sc.drain_start_ms}",
    )

    return checks


def all_passed(checks: list[Check]) -> bool:
    return all(c.ok for c in checks)
