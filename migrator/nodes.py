"""Cluster nodes: the decommissioning source and the target continuation."""

from __future__ import annotations

import hashlib
import json
from collections import deque
from typing import Any

from .bus import Bus, Msg
from .config import RunConfig
from .metrics import Metrics
from .model import Trace, decode_records, new_id, sha256_hex
from .oracle import ContinuationProcessor
from .scenario import FaultDirector, TaskSpec
from .sim import Sim
from .store import SegmentStore, StoreError


def _ceil_div(a: int, b: int) -> int:
    return max(1, (a + b - 1) // b)


class SourceNode:
    """Writes task segments into one partition and serves migration fetches."""

    name = "source-1"

    def __init__(
        self,
        sim: Sim,
        bus: Bus,
        cfg: RunConfig,
        store: SegmentStore,
        director: FaultDirector,
        metrics: Metrics,
        trace: Trace,
    ) -> None:
        self.sim = sim
        self.bus = bus
        self.cfg = cfg
        self.store = store
        self.director = director
        self.metrics = metrics
        self.trace = trace
        self.epoch = cfg.epoch
        self.state = "ACTIVE"  # ACTIVE -> DRAINING -> SEALED -> FREED
        self.active_writers = 0
        self.freed_at: int | None = None
        self.scheduler: Any = None
        bus.handlers[self.name] = self.handle

    # ------------------------------------------------------------- messaging

    def send(
        self,
        kind: str,
        dst: str,
        payload: dict[str, Any],
        *,
        epoch: int | None = None,
        **bus_kw: Any,
    ) -> Msg:
        msg = Msg(
            kind=kind,
            src=self.name,
            dst=dst,
            epoch=self.epoch if epoch is None else epoch,
            sent_at=self.sim.now,
            msg_id=new_id("msg"),
            payload=payload,
        )
        self.bus.send(msg, **bus_kw)
        self.trace.add(
            self.sim.now,
            f"SEND:{kind}",
            self.name,
            dst=dst,
            segment_id=payload.get("segment_id"),
            transfer_id=payload.get("transfer_id"),
            attempt=payload.get("attempt"),
        )
        return msg

    def handle(self, msg: Msg) -> None:
        self.trace.add(
            self.sim.now,
            f"RECV:{msg.kind}",
            self.name,
            src=msg.src,
            epoch=msg.epoch,
            segment_id=msg.payload.get("segment_id"),
        )
        if msg.kind == "DRAIN_BEGIN":
            if msg.epoch < self.epoch:
                self.metrics.inc("fenced_control_rejected")
                return
            self.epoch = msg.epoch
            self.state = "DRAINING"
            self.trace.add(self.sim.now, "SOURCE_DRAINING", self.name, epoch=self.epoch)
            self.send("DRAIN_ACK", "controller", {"state": self.state})
        elif msg.kind == "POLL_STATUS":
            self.send(
                "STATUS_LIST",
                "controller",
                {"entries": self.store.entries(), "active_writers": self.active_writers},
            )
        elif msg.kind == "SEAL":
            if msg.epoch != self.epoch:
                self.metrics.inc("fenced_control_rejected")
                return
            self.state = "SEALED"
            count, freed = self.store.sweep_orphans()
            self.metrics.inc("orphans_swept", count)
            entries = self.store.entries()
            digest = hashlib.sha256(
                json.dumps(
                    sorted((e["segment_id"], e["sha256"]) for e in entries),
                    sort_keys=True,
                ).encode()
            ).hexdigest()
            self.trace.add(
                self.sim.now,
                "SOURCE_SEALED",
                self.name,
                segments=len(entries),
                orphans_swept=count,
            )
            self.send(
                "SEAL_ACK",
                "controller",
                {"digest": digest, "entries": entries, "orphans_swept": count},
            )
        elif msg.kind == "FETCH_REQ":
            self._on_fetch(msg)
        elif msg.kind == "RECLAIM_SEGMENT":
            if msg.epoch != self.epoch:
                self.metrics.inc("fenced_control_rejected")
                self.trace.add(self.sim.now, "RECLAIM_FENCED", self.name,
                               segment_id=msg.payload.get("segment_id"))
                return
            sid = msg.payload["segment_id"]
            freed = self.store.reclaim_segment(sid, expected_sha=msg.payload.get("sha256"))
            self.metrics.inc("source_reclaimed_bytes", freed)
            self.trace.add(self.sim.now, "SEGMENT_RECLAIMED_SOURCE", self.name,
                           segment_id=sid, bytes=freed)
            self.send(
                "RECLAIM_ACK",
                "controller",
                {"segment_id": sid, "sha256": msg.payload.get("sha256"), "freed_bytes": freed},
            )
        elif msg.kind == "RECLAIM_ALL":
            if msg.epoch != self.epoch:
                self.metrics.inc("fenced_control_rejected")
                return
            freed_final, orphan_freed = self.store.reclaim_all()
            self.state = "FREED"
            self.freed_at = self.sim.now
            self.metrics.inc("source_reclaimed_bytes", freed_final + orphan_freed)
            self.trace.add(
                self.sim.now,
                "SOURCE_FREED",
                self.name,
                freed_final_bytes=freed_final,
                orphan_bytes=orphan_freed,
            )
            self.send(
                "RECLAIM_COMPLETE",
                "controller",
                {
                    "freed_final_bytes": freed_final,
                    "orphan_bytes": orphan_freed,
                    "freed_at": self.sim.now,
                },
            )
        else:
            self.trace.add(self.sim.now, "UNHANDLED_MESSAGE", self.name, kind=msg.kind)

    # ------------------------------------------------------- task write path

    def dispatch_task(self, task: TaskSpec, dispatch_attempt: int) -> None:
        self.metrics.inc("tasks_dispatched")
        self.trace.add(
            self.sim.now,
            "TASK_DISPATCH",
            self.name,
            task_id=task.task_id,
            dispatch_attempt=dispatch_attempt,
            segments=len(task.segments),
        )
        self._run_segment(task, 0, dispatch_attempt)

    def _run_segment(self, task: TaskSpec, idx: int, dispatch_attempt: int) -> None:
        if idx >= len(task.segments):
            self.trace.add(
                self.sim.now,
                "TASK_COMPLETE_ON_SOURCE",
                self.name,
                task_id=task.task_id,
                dispatch_attempt=dispatch_attempt,
            )
            if self.scheduler is not None:
                self.scheduler.on_task_done(task.task_id, dispatch_attempt)
            return

        seg = task.segments[idx]
        existing = self.store.get_entry(seg.segment_id)
        if existing is not None:
            if existing["sha256"] != seg.sha256:
                raise StoreError(
                    f"segment {seg.segment_id} republished with different content"
                )
            self.trace.add(
                self.sim.now,
                "SEGMENT_ALREADY_PERSISTED_SKIP",
                self.name,
                segment_id=seg.segment_id,
            )
            self.sim.schedule_delay(
                0,
                lambda: self._run_segment(task, idx + 1, dispatch_attempt),
                label="skip-persisted-segment",
            )
            return

        attempt_no = self.director.begin_write_attempt(seg.segment_id)
        fault = self.director.write_interrupt(seg.segment_id)
        size = seg.size
        path = self.store.begin_write(seg.segment_id, attempt_no, size)
        self.active_writers += 1
        write_ms = _ceil_div(size, self.cfg.source_write_bw) + 1

        if fault is not None and fault.attempt == attempt_no:
            if fault.fail_stage == "before_publish":
                prefix = seg.payload
                interrupt_delay = write_ms
            else:
                prefix_len = max(1, int(size * fault.fail_fraction))
                prefix = seg.payload[:prefix_len]
                interrupt_delay = _ceil_div(prefix_len, self.cfg.source_write_bw) + 1
            self.sim.schedule_delay(
                interrupt_delay,
                lambda: self._on_write_interrupted(
                    task, seg, path, attempt_no, size, prefix, fault, dispatch_attempt
                ),
                label="write-interrupt",
            )
        else:
            self.sim.schedule_delay(
                write_ms,
                lambda: self._on_write_complete(
                    task, seg, path, attempt_no, idx, dispatch_attempt
                ),
                label="write-complete",
            )

    def _on_write_interrupted(
        self,
        task: TaskSpec,
        seg: Any,
        path: Any,
        attempt_no: int,
        planned_size: int,
        prefix: bytes,
        fault: Any,
        dispatch_attempt: int,
    ) -> None:
        self.active_writers -= 1
        actual = self.store.interrupt_write(path, planned_size, prefix)
        self.metrics.inc("write_interrupted")
        self.trace.add(
            self.sim.now,
            "WRITE_INTERRUPTED",
            self.name,
            segment_id=seg.segment_id,
            write_attempt=attempt_no,
            stage=fault.fail_stage,
            partial_bytes=actual,
        )
        # WAL-style recovery removes the orphaned temp file.
        self.sim.schedule_delay(
            fault.recovery_delay_ms,
            lambda: self._recover_orphans(seg.segment_id),
            label="orphan-recovery",
        )
        # The job scheduler retries the whole task; already-persisted segments
        # are skipped on the re-run (idempotent task retry).
        if self.scheduler is not None:
            self.scheduler.on_task_write_failed(
                task, dispatch_attempt, seg.segment_id, task.retry_delay_ms
            )

    def _recover_orphans(self, segment_id: str) -> None:
        count, freed = self.store.recover_orphans()
        self.metrics.inc("orphans_swept", count)
        if count:
            self.trace.add(
                self.sim.now,
                "ORPHAN_SWEEP",
                self.name,
                segment_id=segment_id,
                files=count,
                bytes_freed=freed,
            )

    def _on_write_complete(
        self,
        task: TaskSpec,
        seg: Any,
        path: Any,
        attempt_no: int,
        idx: int,
        dispatch_attempt: int,
    ) -> None:
        self.active_writers -= 1
        digest = self.store.complete_write(
            path,
            seg.segment_id,
            seg.payload,
            meta={
                "job_id": seg.job_id,
                "task_id": seg.task_id,
                "index": seg.index,
                "committed_at": self.sim.now,
                "write_attempt": attempt_no,
            },
        )
        self.metrics.inc("segments_persisted")
        self.metrics.inc("bytes_persisted", seg.size)
        self.metrics.timings.setdefault("first_persisted_ms", self.sim.now)
        self.trace.add(
            self.sim.now,
            "SEGMENT_PERSISTED",
            self.name,
            segment_id=seg.segment_id,
            task_id=seg.task_id,
            write_attempt=attempt_no,
            bytes=seg.size,
            sha256=digest[:12],
        )
        # Advisory commit receipt fanned out to coordinator and partition
        # consumers (the target). Receipts are hints; the manifest + verified
        # bytes are authoritative.
        receipt_id = f"rcpt:{seg.segment_id}:a{attempt_no}"
        for dst in ("controller", "target-1"):
            self.send(
                "COMMIT_RECEIPT",
                dst,
                {
                    "receipt_id": receipt_id,
                    "segment_id": seg.segment_id,
                    "sha256": digest,
                    "size": seg.size,
                    "task_id": seg.task_id,
                    "write_attempt": attempt_no,
                },
            )
        if idx + 1 < len(task.segments):
            self.sim.schedule_delay(
                0,
                lambda: self._run_segment(task, idx + 1, dispatch_attempt),
                label="next-segment",
            )
        elif self.scheduler is not None:
            self.scheduler.on_task_done(task.task_id, dispatch_attempt)

    # ------------------------------------------------------------- data plane

    def _on_fetch(self, msg: Msg) -> None:
        p = msg.payload
        sid = p["segment_id"]
        entry = self.store.get_entry(sid)
        if entry is None:
            self.send(
                "FETCH_MISSING",
                "target-1",
                {
                    "transfer_id": p["transfer_id"],
                    "attempt": p["attempt"],
                    "segment_id": sid,
                },
            )
            return
        size = int(entry["size"])
        read_ms = _ceil_div(size, self.cfg.source_read_bw) + 1
        self.sim.schedule_delay(
            read_ms, lambda m=msg, e=entry: self._send_transfer(m, e), label="source-read"
        )

    def _send_transfer(self, req_msg: Msg, entry: dict[str, Any]) -> None:
        p = req_msg.payload
        sid = p["segment_id"]
        data = self.store.read_segment(sid)
        if sha256_hex(data) != entry["sha256"]:
            raise StoreError(f"source read-back hash mismatch for {sid}")
        fault = self.director.migration_fault_for(sid, int(p["attempt"]))
        duplicate = bool(fault is not None and fault.dup_transfer)
        self.metrics.inc("bytes_transferred", len(data))
        self.send(
            "TRANSFER_SEGMENT",
            "target-1",
            {
                "transfer_id": p["transfer_id"],
                "attempt": p["attempt"],
                "segment_id": sid,
                "sha256": entry["sha256"],
                "size": len(data),
                "data": data,
            },
            duplicate=duplicate,
        )
        self.trace.add(
            self.sim.now,
            "TRANSFER_SENT",
            self.name,
            segment_id=sid,
            attempt=p["attempt"],
            bytes=len(data),
            duplicated=duplicate,
        )


class TargetNode:
    """Receives segments, verifies, publishes and runs continuation once."""

    name = "target-1"

    def __init__(
        self,
        sim: Sim,
        bus: Bus,
        cfg: RunConfig,
        store: SegmentStore,
        director: FaultDirector,
        processor: ContinuationProcessor,
        metrics: Metrics,
        trace: Trace,
    ) -> None:
        self.sim = sim
        self.bus = bus
        self.cfg = cfg
        self.store = store
        self.director = director
        self.processor = processor
        self.metrics = metrics
        self.trace = trace
        self.epoch = cfg.epoch
        self.seen_receipt_ids: set[str] = set()
        #: bounded continuation compute pool (segment_id, verified payload)
        self.compute_queue: deque[tuple[str, bytes]] = deque()
        self.compute_busy = 0
        bus.handlers[self.name] = self.handle

    def send(self, kind: str, dst: str, payload: dict[str, Any], **bus_kw: Any) -> Msg:
        msg = Msg(
            kind=kind,
            src=self.name,
            dst=dst,
            epoch=self.epoch,
            sent_at=self.sim.now,
            msg_id=new_id("msg"),
            payload=payload,
        )
        self.bus.send(msg, **bus_kw)
        self.trace.add(
            self.sim.now,
            f"SEND:{kind}",
            self.name,
            dst=dst,
            segment_id=payload.get("segment_id"),
            transfer_id=payload.get("transfer_id"),
            attempt=payload.get("attempt"),
        )
        return msg

    def handle(self, msg: Msg) -> None:
        self.trace.add(
            self.sim.now,
            f"RECV:{msg.kind}",
            self.name,
            src=msg.src,
            epoch=msg.epoch,
            segment_id=msg.payload.get("segment_id"),
        )
        if msg.kind == "MIGRATE_ASSIGN":
            self._on_assign(msg)
        elif msg.kind == "TRANSFER_SEGMENT":
            self._on_transfer(msg)
        elif msg.kind == "COMMIT_RECEIPT":
            self._on_commit_receipt(msg)
        elif msg.kind == "FETCH_MISSING":
            self.metrics.inc("fetch_missing")
            self.send(
                "MIGRATE_NACK",
                "controller",
                {
                    "transfer_id": msg.payload["transfer_id"],
                    "attempt": msg.payload["attempt"],
                    "segment_id": msg.payload["segment_id"],
                    "reason": "fetch_missing",
                },
            )
        elif msg.kind == "JOB_DONE":
            self.trace.add(self.sim.now, "TARGET_JOB_DONE", self.name)
        else:
            self.trace.add(self.sim.now, "UNHANDLED_MESSAGE", self.name, kind=msg.kind)

    def _on_assign(self, msg: Msg) -> None:
        p = msg.payload
        sid = p["segment_id"]
        tid = p["transfer_id"]
        attempt = int(p["attempt"])
        if msg.epoch < self.epoch:
            self.metrics.inc("stale_assign_fenced")
            self.trace.add(self.sim.now, "ASSIGN_FENCED", self.name, segment_id=sid,
                           msg_epoch=msg.epoch, current_epoch=self.epoch)
            return
        existing = self.store.get_entry(sid)
        if existing is not None:
            if existing["sha256"] == p["sha256"]:
                # Retried assignment for an already-durable segment: ack at once.
                self.metrics.inc("duplicate_assignments")
                self.trace.add(self.sim.now, "ASSIGN_IDEMPOTENT_ACK", self.name,
                               segment_id=sid, attempt=attempt)
                self._send_ack(tid, attempt, sid, p["sha256"], already=True)
                return
            raise StoreError(f"assignment hash conflict for {sid}")

        self.trace.add(self.sim.now, "MIGRATION_TASK_RECEIVED", self.name,
                       segment_id=sid, transfer_id=tid, attempt=attempt, bytes=p["size"])
        self.send(
            "FETCH_REQ",
            "source-1",
            {"transfer_id": tid, "attempt": attempt, "segment_id": sid,
             "sha256": p["sha256"]},
        )

    def _on_transfer(self, msg: Msg) -> None:
        p = msg.payload
        sid = p["segment_id"]
        tid = p["transfer_id"]
        attempt = int(p["attempt"])
        expected = p["sha256"]
        size = int(p["size"])
        data: bytes = p["data"]

        existing = self.store.get_entry(sid)
        if existing is not None and existing["sha256"] == expected:
            self.metrics.inc("duplicate_transfer_data")
            self.trace.add(self.sim.now, "TRANSFER_DUPLICATE_DISCARDED", self.name,
                           segment_id=sid, transfer_id=tid)
            self._send_ack(tid, attempt, sid, expected, already=True)
            return

        self.store.begin_staging(tid, sid, size)
        write_ms = _ceil_div(size, self.cfg.target_write_bw) + 1
        fault = self.director.migration_fault_for(sid, attempt)
        corrupt = bool(fault is not None and fault.corrupt)
        self.sim.schedule_delay(
            write_ms,
            lambda: self._ingest(tid, sid, attempt, expected, data, corrupt),
            label="target-ingest",
        )

    def _ingest(
        self,
        tid: str,
        sid: str,
        attempt: int,
        expected_sha: str,
        data: bytes,
        corrupt: bool,
    ) -> None:
        if corrupt:
            buf = bytearray(data)
            buf[len(buf) // 2] ^= 0xFF
            data = bytes(buf)
            self.metrics.inc("corrupt_transfers")
            self.trace.add(self.sim.now, "TRANSFER_CORRUPTED_INJECTED", self.name,
                           segment_id=sid, attempt=attempt)

        status, digest = self.store.commit_staging(tid, sid, data, expected_sha)
        if status == "bad_hash":
            self.metrics.inc("checksum_failures")
            self.trace.add(self.sim.now, "CHECKSUM_REJECT", self.name,
                           segment_id=sid, attempt=attempt, expected=expected_sha[:12],
                           actual=digest[:12])
            self._send_nack(tid, attempt, sid, "checksum_mismatch")
            return

        if status == "duplicate":
            self.metrics.inc("duplicate_ingest")
            self.trace.add(self.sim.now, "INGEST_DUPLICATE", self.name, segment_id=sid)
            self._send_ack(tid, attempt, sid, expected_sha, already=True)
            return

        # Verified and atomically published -> the handoff is durable: ACK the
        # controller immediately so the source copy can be reclaimed.
        self._send_ack(tid, attempt, sid, expected_sha, already=False)
        # Continuation processing is asynchronous, bounded and guarded by the
        # record-level exactly-once ledger.
        self._enqueue_compute(sid, data)

    def _enqueue_compute(self, sid: str, data: bytes) -> None:
        self.compute_queue.append((sid, data))
        self._pump_compute()

    def _pump_compute(self) -> None:
        while (
            self.compute_busy < self.cfg.compute_concurrency
            and self.compute_queue
        ):
            sid, data = self.compute_queue.popleft()
            self.compute_busy += 1
            compute_ms = _ceil_div(len(data), self.cfg.target_compute_bw) + 2
            self.sim.schedule_delay(
                compute_ms,
                lambda s=sid, d=data: self._finish_compute(s, d),
                label="continuation-compute",
            )

    def _finish_compute(self, sid: str, data: bytes) -> None:
        self.compute_busy -= 1
        records = decode_records(data)
        result = self.processor.process_segment(sid, records)
        self.store.write_output(sid, result)
        self.metrics.inc("segments_processed")
        self.metrics.timings.setdefault("first_processed_ms", self.sim.now)
        self.metrics.timings["last_processed_ms"] = self.sim.now
        self.trace.add(
            self.sim.now,
            "SEGMENT_PROCESSED",
            self.name,
            segment_id=sid,
            records=len(records),
            result=result.decode("ascii", errors="replace")[:12],
        )
        self._pump_compute()

    def _send_ack(
        self, tid: str, attempt: int, sid: str, sha: str, *, already: bool
    ) -> None:
        fault = self.director.migration_fault_for(sid, attempt)
        drop = bool(fault is not None and fault.drop_ack)
        msg = self.send(
            "MIGRATE_ACK",
            "controller",
            {
                "transfer_id": tid,
                "attempt": attempt,
                "segment_id": sid,
                "sha256": sha,
                "already_present": already,
            },
            drop=drop,
        )
        if drop:
            self.trace.add(self.sim.now, "ACK_DROPPED_INJECTED", self.name,
                           segment_id=sid, attempt=attempt, msg_id=msg.msg_id)

    def _send_nack(self, tid: str, attempt: int, sid: str, reason: str) -> None:
        self.send(
            "MIGRATE_NACK",
            "controller",
            {
                "transfer_id": tid,
                "attempt": attempt,
                "segment_id": sid,
                "reason": reason,
            },
        )

    def _on_commit_receipt(self, msg: Msg) -> None:
        """Advisory source receipt. Fenced by epoch and deduped by receipt id."""
        p = msg.payload
        sid = p.get("segment_id", "?")
        if msg.epoch < self.epoch:
            self.metrics.inc("stale_epoch_receipts")
            self.trace.add(
                self.sim.now,
                "STALE_RECEIPT_FENCED",
                self.name,
                segment_id=sid,
                msg_epoch=msg.epoch,
                current_epoch=self.epoch,
                receipt_id=p.get("receipt_id"),
            )
            return
        receipt_id = p.get("receipt_id", msg.msg_id)
        if receipt_id in self.seen_receipt_ids:
            self.metrics.inc("duplicate_receipts")
            self.trace.add(self.sim.now, "RECEIPT_DEDUPED", self.name,
                           segment_id=sid, receipt_id=receipt_id)
            return
        self.seen_receipt_ids.add(receipt_id)
        self.metrics.inc("advisory_receipts")
        already_processed = sid in self.processor.segments_processed
        self.trace.add(
            self.sim.now,
            "COMMIT_RECEIPT_SEEN",
            self.name,
            segment_id=sid,
            epoch=msg.epoch,
            after_processed=already_processed,
        )
