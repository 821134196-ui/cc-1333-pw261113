"""Job scheduler, migration strategies and the decommission controller.

The controller is the single place that owns the migration state machine:

* it starts a fenced decommission epoch and polls the source manifest;
* strategies decide *when* each persisted segment enters migration
  (pointwise: immediately; barrier: only after the sealed final manifest);
* assignments are at-least-once with adaptive timeouts and new transfer ids;
* ACKs are correlated by ``(segment_id, sha256)`` — never by transfer id, so
  late/duplicate receipts cannot double-count;
* reclamation is triggered only after a verified target ACK, and the node is
  freed only after the final reclaim confirmation.
"""

from __future__ import annotations

import hashlib
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Callable

from .bus import Bus, Msg
from .config import RunConfig
from .metrics import Metrics
from .model import Trace, new_id
from .scenario import Scenario, TaskSpec
from .sim import Sim
from .store import SegmentStore


# ---------------------------------------------------------------- scheduler

class JobScheduler:
    """Dispatches the batch's tasks at their planned (possibly very late) times."""

    def __init__(
        self,
        sim: Sim,
        scenario: Scenario,
        source: Any,
        metrics: Metrics,
        trace: Trace,
    ) -> None:
        self.sim = sim
        self.scenario = scenario
        self.source = source
        self.metrics = metrics
        self.trace = trace
        self.tasks: dict[str, TaskSpec] = {t.task_id: t for t in scenario.tasks}
        self.done: set[str] = set()
        self.dispatch_attempts: dict[str, int] = {}

        for task in scenario.tasks:
            self.sim.schedule_at(
                task.submit_at_ms,
                lambda t=task: self._submit(t),
                label=f"job-submit:{task.task_id}",
            )

    def _submit(self, task: TaskSpec) -> None:
        self.metrics.inc("tasks_submitted")
        self.dispatch_attempts[task.task_id] = 1
        self.trace.add(self.sim.now, "JOB_TASK_SUBMITTED", "scheduler",
                       task_id=task.task_id, submit_at=task.submit_at_ms)
        self.source.dispatch_task(task, dispatch_attempt=1)

    def on_task_done(self, task_id: str, dispatch_attempt: int) -> None:
        self.done.add(task_id)
        self.metrics.inc("tasks_done")
        self.trace.add(self.sim.now, "SCHEDULER_TASK_DONE", "scheduler",
                       task_id=task_id, dispatch_attempt=dispatch_attempt,
                       done=len(self.done), total=len(self.tasks))

    def on_task_write_failed(
        self,
        task: TaskSpec,
        dispatch_attempt: int,
        failed_segment: str,
        retry_delay_ms: int,
    ) -> None:
        self.metrics.inc("task_retries")
        next_attempt = dispatch_attempt + 1
        self.dispatch_attempts[task.task_id] = next_attempt
        self.trace.add(
            self.sim.now,
            "SCHEDULER_TASK_RETRY",
            "scheduler",
            task_id=task.task_id,
            failed_segment=failed_segment,
            next_attempt=next_attempt,
            delay_ms=retry_delay_ms,
        )
        self.sim.schedule_delay(
            retry_delay_ms,
            lambda: self.source.dispatch_task(task, dispatch_attempt=next_attempt),
            label=f"task-redispatch:{task.task_id}",
        )

    @property
    def all_tasks_done(self) -> bool:
        return len(self.done) == len(self.tasks)


# ---------------------------------------------------------------- strategies

class MigrationStrategy:
    name = "base"

    def on_new_entries(self, ctrl: "MigrationController", entries: list[dict[str, Any]]) -> None:
        raise NotImplementedError

    def on_sealed(self, ctrl: "MigrationController", final_entries: list[dict[str, Any]]) -> None:
        raise NotImplementedError


class PointwiseStrategy(MigrationStrategy):
    """Migrate each persisted segment as soon as the manifest exposes it."""

    name = "pointwise"

    def on_new_entries(self, ctrl: "MigrationController", entries: list[dict[str, Any]]) -> None:
        for entry in entries:
            ctrl.enqueue(entry["segment_id"], reason="persisted")

    def on_sealed(self, ctrl: "MigrationController", final_entries: list[dict[str, Any]]) -> None:
        # Final reconciliation picks up anything the polling path missed.
        for entry in final_entries:
            ctrl.enqueue(entry["segment_id"], reason="seal-reconcile")


class BarrierStrategy(MigrationStrategy):
    """Hold all segments until the whole batch is committed and sealed."""

    name = "barrier"

    def on_new_entries(self, ctrl: "MigrationController", entries: list[dict[str, Any]]) -> None:
        # Manifest observations are recorded by the controller; no migration yet.
        for entry in entries:
            ctrl.trace.add(ctrl.sim.now, "BARRIER_HOLD_SEGMENT", "controller",
                           segment_id=entry["segment_id"])

    def on_sealed(self, ctrl: "MigrationController", final_entries: list[dict[str, Any]]) -> None:
        for entry in final_entries:
            ctrl.enqueue(entry["segment_id"], reason="batch-sealed")


def build_strategy(name: str) -> MigrationStrategy:
    if name == "pointwise":
        return PointwiseStrategy()
    if name == "barrier":
        return BarrierStrategy()
    raise KeyError(f"unknown strategy {name!r}")


# ---------------------------------------------------------------- controller

@dataclass
class MigState:
    attempt: int = 0
    transfer_id: str = ""
    assigned_at: int = 0
    acked: bool = False
    acked_at: int | None = None
    slot_held: bool = False


class MigrationController:
    name = "controller"

    def __init__(
        self,
        sim: Sim,
        bus: Bus,
        cfg: RunConfig,
        scenario: Scenario,
        source: Any,
        target: Any,
        scheduler: JobScheduler,
        metrics: Metrics,
        trace: Trace,
    ) -> None:
        self.sim = sim
        self.bus = bus
        self.cfg = cfg
        self.scenario = scenario
        self.source = source
        self.target = target
        self.scheduler = scheduler
        self.metrics = metrics
        self.trace = trace
        self.epoch = cfg.epoch
        self.strategy = build_strategy(cfg.strategy_name)

        self.expected_ids: list[str] = list(scenario.segment_ids)
        self.seen: dict[str, dict[str, Any]] = {}
        self.final_entries: dict[str, dict[str, Any]] = {}
        self.pending: dict[str, MigState] = {}
        self.acked: dict[str, dict[str, Any]] = {}
        self.reclaimed: set[str] = set()

        self.queue: deque[str] = deque()
        self.inflight = 0

        self.drain_started = False
        self.seal_ready_at: int | None = None
        self.seal_sent = False
        self.seal_acked = False
        self.reclaim_all_sent = False
        self.freed = False
        self.node_freed_at: int | None = None
        self.first_assign_at: int | None = None

        self.assign_log: list[dict[str, Any]] = []
        self.assign_hooks: list[Callable[[], None]] = []

        bus.handlers[self.name] = self.handle

    # ------------------------------------------------------------- lifecycle

    def start(self) -> None:
        self.sim.schedule_at(
            self.scenario.drain_start_ms, self.begin_drain, label="decommission-start"
        )

    def begin_drain(self) -> None:
        self.drain_started = True
        self.metrics.timings["drain_start_ms"] = self.sim.now
        self.trace.add(self.sim.now, "DRAIN_BEGIN", "controller", epoch=self.epoch)
        self._send(
            "DRAIN_BEGIN", "source-1", {"epoch": self.epoch,
                                        "drain_start_ms": self.sim.now}
        )
        # Manifest polling starts only once the decommission epoch is open.
        self._poll_loop()

    def _poll_loop(self) -> None:
        if self.freed:
            return
        self._send("POLL_STATUS", "source-1", {"epoch": self.epoch})
        self.sim.schedule_delay(
            self.cfg.poll_interval_ms, self._poll_loop, label="manifest-poll"
        )

    def _send(self, kind: str, dst: str, payload: dict[str, Any], **kw: Any) -> Msg:
        msg = Msg(
            kind=kind, src=self.name, dst=dst, epoch=self.epoch,
            sent_at=self.sim.now, msg_id=new_id("msg"), payload=payload,
        )
        self.bus.send(msg, **kw)
        return msg

    def handle(self, msg: Msg) -> None:
        self.trace.add(self.sim.now, f"RECV:{msg.kind}", self.name, src=msg.src,
                       segment_id=msg.payload.get("segment_id"), epoch=msg.epoch)
        if msg.kind == "DRAIN_ACK":
            self.trace.add(self.sim.now, "DRAIN_ACKED", "controller")
        elif msg.kind == "STATUS_LIST":
            self._on_status_list(msg)
        elif msg.kind == "SEAL_ACK":
            self._on_seal_ack(msg)
        elif msg.kind == "MIGRATE_ACK":
            self._on_ack(msg)
        elif msg.kind == "MIGRATE_NACK":
            self._on_nack(msg)
        elif msg.kind == "RECLAIM_ACK":
            self.reclaimed.add(msg.payload["segment_id"])
            self.metrics.inc("reclaims")
            self.trace.add(self.sim.now, "RECLAIM_ACKED", "controller",
                           segment_id=msg.payload["segment_id"])
            self._maybe_finish()
        elif msg.kind == "RECLAIM_COMPLETE":
            self._on_reclaim_complete(msg)
        elif msg.kind == "COMMIT_RECEIPT":
            # Coordinator-side view of the advisory receipt stream.
            if msg.epoch < self.epoch:
                self.metrics.inc("stale_epoch_receipts")
                self.trace.add(self.sim.now, "STALE_RECEIPT_FENCED", "controller",
                               segment_id=msg.payload.get("segment_id"),
                               msg_epoch=msg.epoch)
            else:
                self.metrics.inc("advisory_receipts")
        else:
            self.trace.add(self.sim.now, "UNHANDLED_MESSAGE", self.name, kind=msg.kind)

    # ------------------------------------------------------- manifest / seal

    def _on_status_list(self, msg: Msg) -> None:
        entries = msg.payload["entries"]
        new_entries: list[dict[str, Any]] = []
        for entry in entries:
            sid = entry["segment_id"]
            if sid in self.seen:
                if self.seen[sid]["sha256"] != entry["sha256"]:
                    raise RuntimeError(
                        f"manifest hash changed for persisted segment {sid}"
                    )
                continue
            self.seen[sid] = dict(entry)
            self.metrics.inc("manifest_seen")
            self.metrics.timings.setdefault("first_manifest_seen_ms", self.sim.now)
            new_entries.append(dict(entry))
        if new_entries:
            self.strategy.on_new_entries(self, new_entries)
        self._maybe_seal(int(msg.payload.get("active_writers", 0)))

    def _maybe_seal(self, active_writers: int) -> None:
        if self.seal_sent or self.freed:
            return
        if not self.scheduler.all_tasks_done or active_writers != 0:
            return
        if self.seal_ready_at is None:
            self.seal_ready_at = self.sim.now
        if self.sim.now < self.seal_ready_at + self.cfg.seal_grace_ms:
            return
        self.seal_sent = True
        self.metrics.timings["seal_sent_ms"] = self.sim.now
        self.trace.add(self.sim.now, "SEAL_SENT", "controller",
                       pending_segments=len(self.expected_ids) - len(self.acked))
        self._send("SEAL", "source-1", {"epoch": self.epoch})

    def _on_seal_ack(self, msg: Msg) -> None:
        self.seal_acked = True
        self.metrics.timings["sealed_at_ms"] = self.sim.now
        entries = msg.payload["entries"]
        self.final_entries = {e["segment_id"]: dict(e) for e in entries}
        for entry in entries:
            sid = entry["segment_id"]
            if sid not in self.seen:
                self.seen[sid] = dict(entry)
        digest = msg.payload.get("digest")
        self.trace.add(self.sim.now, "FINAL_MANIFEST_RECEIVED", "controller",
                       segments=len(entries), digest=digest[:12] if digest else None)
        self.strategy.on_sealed(self, list(self.final_entries.values()))
        self._reconcile()
        self._maybe_finish()

    def _reconcile(self) -> None:
        """Guarantee every segment in the sealed manifest has a migration."""
        missing = [sid for sid in self.expected_ids
                   if sid not in self.acked and sid not in self.pending]
        for sid in missing:
            self.trace.add(self.sim.now, "RECONCILE_ASSIGN", "controller", segment_id=sid)
            self.enqueue(sid, reason="reconcile")

    # ------------------------------------------------------- migration state

    def enqueue(self, segment_id: str, *, reason: str = "") -> None:
        if segment_id in self.acked or segment_id in self.pending:
            return
        self.pending[segment_id] = MigState()
        self.queue.append(segment_id)
        self.trace.add(self.sim.now, "ENQUEUE_MIGRATION", "controller",
                       segment_id=segment_id, reason=reason,
                       queue_depth=len(self.queue), inflight=self.inflight)
        self._pump()

    def _pump(self) -> None:
        while self.inflight < self.cfg.max_inflight and self.queue:
            sid = self.queue.popleft()
            state = self.pending.get(sid)
            if state is None or state.acked:
                continue
            self._dispatch(sid, state)

    def _dispatch(self, sid: str, state: MigState) -> None:
        state.attempt += 1
        state.transfer_id = new_id("tx")
        state.assigned_at = self.sim.now
        state.slot_held = True
        self.inflight += 1

        entry = self.seen.get(sid) or self.final_entries.get(sid)
        if entry is None:
            raise RuntimeError(f"cannot assign unknown segment {sid}")

        if self.first_assign_at is None:
            self.first_assign_at = self.sim.now
            self.metrics.timings["first_assign_ms"] = self.sim.now
            for hook in list(self.assign_hooks):
                hook()

        self.assign_log.append({
            "at": self.sim.now, "segment_id": sid, "attempt": state.attempt,
            "transfer_id": state.transfer_id, "sha256": entry["sha256"],
            "size": int(entry["size"]), "strategy": self.strategy.name,
        })
        self.metrics.inc("assignments")
        self.metrics.inc("transfer_attempts")
        self.trace.add(self.sim.now, "MIGRATE_ASSIGN_SENT", "controller",
                      segment_id=sid, attempt=state.attempt,
                      transfer_id=state.transfer_id, inflight=self.inflight)

        self._send(
            "MIGRATE_ASSIGN",
            "target-1",
            {
                "transfer_id": state.transfer_id,
                "attempt": state.attempt,
                "segment_id": sid,
                "sha256": entry["sha256"],
                "size": int(entry["size"]),
                "source": "source-1",
            },
        )

        timeout = self.cfg.ack_timeout_for(int(entry["size"]))
        token = state.attempt
        self.sim.schedule_delay(
            timeout,
            lambda: self._on_timeout(sid, token),
            label=f"ack-timeout:{sid}:{token}",
        )

    def _release_slot(self, state: MigState) -> None:
        if state.slot_held:
            state.slot_held = False
            self.inflight = max(0, self.inflight - 1)

    def _on_timeout(self, sid: str, token: int) -> None:
        state = self.pending.get(sid)
        if state is None or state.acked or state.attempt != token:
            return  # superseded by a later attempt or already resolved
        self.metrics.inc("timeouts")
        self.trace.add(self.sim.now, "ACK_TIMEOUT_RETRY", "controller",
                       segment_id=sid, attempt=token)
        self._release_slot(state)
        if state.attempt >= self.cfg.max_attempts:
            raise RuntimeError(f"segment {sid} exceeded max migration attempts")
        self.sim.schedule_delay(
            self.cfg.retry_backoff_ms,
            lambda: self._retry(sid),
            label=f"retry-dispatch:{sid}",
        )
        self._pump()

    def _retry(self, sid: str) -> None:
        state = self.pending.get(sid)
        if state is None or state.acked:
            return
        self.metrics.inc("retries")
        self._dispatch(sid, state)

    def _on_ack(self, msg: Msg) -> None:
        p = msg.payload
        sid = p["segment_id"]
        state = self.pending.get(sid)
        entry = self.seen.get(sid) or self.final_entries.get(sid)
        if entry is not None and p.get("sha256") and p["sha256"] != entry["sha256"]:
            raise RuntimeError(f"ACK hash mismatch for {sid}")
        if state is None or state.acked:
            self.metrics.inc("duplicate_acks")
            self.trace.add(self.sim.now, "DUP_ACK_IGNORED", "controller",
                           segment_id=sid, transfer_id=p.get("transfer_id"))
            return

        state.acked = True
        state.acked_at = self.sim.now
        self.acked[sid] = entry or {"segment_id": sid, "sha256": p["sha256"]}
        self._release_slot(state)
        self.metrics.inc("acks")
        self.metrics.timings.setdefault("first_ack_ms", self.sim.now)
        self.metrics.timings[f"ack_{sid}_ms"] = self.sim.now
        self.trace.add(self.sim.now, "MIGRATION_ACKED", "controller",
                       segment_id=sid, attempt=p.get("attempt"),
                       already_present=p.get("already_present"))

        # Reclaim the source copy immediately after the target is durable.
        self._send(
            "RECLAIM_SEGMENT",
            "source-1",
            {"segment_id": sid, "sha256": p["sha256"]},
        )
        self._pump()
        self._maybe_finish()

    def _on_nack(self, msg: Msg) -> None:
        p = msg.payload
        sid = p["segment_id"]
        state = self.pending.get(sid)
        if state is None or state.acked:
            self.metrics.inc("late_nacks")
            return
        self.metrics.inc("nacks")
        self.trace.add(self.sim.now, "MIGRATE_NACK_RETRY", "controller",
                       segment_id=sid, attempt=p.get("attempt"), reason=p.get("reason"))
        self._release_slot(state)
        if state.attempt >= self.cfg.max_attempts:
            raise RuntimeError(f"segment {sid} exceeded max migration attempts")
        self.sim.schedule_delay(
            self.cfg.retry_backoff_ms,
            lambda: self._retry(sid),
            label=f"nack-retry:{sid}",
        )
        self._pump()

    # ------------------------------------------------------------- completion

    def _maybe_finish(self) -> None:
        if self.freed or not self.seal_acked:
            return
        if len(self.acked) < len(self.expected_ids):
            return
        if not all(sid in self.reclaimed for sid in self.acked):
            return
        if self.reclaim_all_sent:
            return
        self.reclaim_all_sent = True
        digest = hashlib.sha256(
            json_dumps_sorted(
                {sid: self.acked[sid].get("sha256") for sid in sorted(self.acked)}
            ).encode()
        ).hexdigest()
        self.trace.add(self.sim.now, "RECLAIM_ALL_SENT", "controller",
                       segments=len(self.acked), digest=digest[:12])
        self._send("RECLAIM_ALL", "source-1", {"digest": digest})

    def _on_reclaim_complete(self, msg: Msg) -> None:
        self.freed = True
        self.node_freed_at = self.sim.now
        self.metrics.timings["node_freed_ms"] = self.sim.now
        self.metrics.timings["time_to_free_ms"] = self.sim.now - self.scenario.drain_start_ms
        self.trace.add(self.sim.now, "NODE_FREED", "controller",
                       time_to_free_ms=self.metrics.timings["time_to_free_ms"])
        self._send("JOB_DONE", "target-1",
                   {"segments": len(self.expected_ids), "epoch": self.epoch})
        # Note: the event loop is stopped by the engine's stop predicate once
        # any trailing injected events (e.g. late stale receipts) have drained.


def json_dumps_sorted(obj: Any) -> str:
    import json

    return json.dumps(obj, sort_keys=True)
