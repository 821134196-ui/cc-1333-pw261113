"""Assemble a scenario + configuration into a runnable cluster simulation."""

from __future__ import annotations

import random
import shutil
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .bus import Bus, Msg
from .config import RunConfig
from .controller import JobScheduler, MigrationController
from .metrics import Metrics
from .model import Trace
from .nodes import SourceNode, TargetNode
from .oracle import ContinuationProcessor
from .scenario import FaultDirector, Scenario
from .sim import Sim
from .store import SegmentStore
from .verify import Check, verify_run


@dataclass
class RunResult:
    scenario: Scenario
    cfg: RunConfig
    sim: Sim
    metrics: Metrics
    trace: Trace
    processor: ContinuationProcessor
    source_store: SegmentStore
    target_store: SegmentStore
    controller: MigrationController
    scheduler: JobScheduler
    workdir: Path | None
    completed: bool
    checks: list[Check] = field(default_factory=list)

    @property
    def sim_now(self) -> int:
        return self.sim.now

    @property
    def pending_events(self) -> int:
        return self.sim.pending()

    @property
    def ok(self) -> bool:
        return self.completed and all(c.ok for c in self.checks)

    def failed_checks(self) -> list[Check]:
        return [c for c in self.checks if not c.ok]

    def summary_row(self) -> dict[str, Any]:
        row: dict[str, Any] = {
            "scenario": self.scenario.name,
            "profile": self.scenario.name.split("-seed")[0],
            "seed": self.scenario.seed,
            "strategy": self.cfg.strategy_name,
            "drain_start_ms": self.scenario.drain_start_ms,
            "completed": self.completed,
            "all_checks_passed": self.ok,
        }
        row.update(self.metrics.summary())
        sealed = self.metrics.timings.get("sealed_at_ms")
        freed = self.metrics.timings.get("node_freed_ms")
        if sealed is not None and freed is not None:
            row["migration_phase_ms"] = max(0, freed - sealed)
        else:
            row["migration_phase_ms"] = 0
        return row


def _fire_stale_receipt(
    sim: Sim,
    bus: Bus,
    director: FaultDirector,
    scenario: Scenario,
    receipt: Any,
) -> None:
    segment = scenario.segment(receipt.segment_id)
    director.mark_stale_fired(receipt)
    bus.send(
        Msg(
            kind="COMMIT_RECEIPT",
            src="source-1",
            dst="target-1",
            epoch=receipt.epoch,
            sent_at=sim.now,
            payload={
                "receipt_id": f"stale-{receipt.note.replace(' ', '-')}-{receipt.segment_id}",
                "segment_id": receipt.segment_id,
                "sha256": segment.sha256,
                "size": segment.size,
                "note": receipt.note,
            },
        )
    )


def run_simulation(scenario: Scenario, cfg: RunConfig | None = None) -> RunResult:
    cfg = cfg or RunConfig()
    rng = random.Random(cfg.seed * 1_000_003 + scenario.seed * 97 + 17)

    owns_workdir = cfg.workdir is None
    if cfg.workdir is not None:
        workdir = Path(cfg.workdir)
        workdir.mkdir(parents=True, exist_ok=True)
    else:
        workdir = Path(
            tempfile.mkdtemp(prefix=f"migrator-{cfg.strategy_name}-{scenario.name}-")
        )

    sim = Sim(rng)
    metrics = Metrics()
    trace = Trace()
    director = FaultDirector(scenario)

    source_store = SegmentStore(workdir / "source", "source-1")
    target_store = SegmentStore(workdir / "target", "target-1")
    bus = Bus(sim, cfg, rng)
    processor = ContinuationProcessor(scenario.expected_records)

    source = SourceNode(sim, bus, cfg, source_store, director, metrics, trace)
    target = TargetNode(sim, bus, cfg, target_store, director, processor, metrics, trace)
    scheduler = JobScheduler(sim, scenario, source, metrics, trace)
    source.scheduler = scheduler
    controller = MigrationController(
        sim, bus, cfg, scenario, source, target, scheduler, metrics, trace
    )

    # Late/old receipts are injected after the target has received its first
    # migration task, exactly as the decommission story describes.
    for receipt in scenario.stale_receipts:
        def schedule(receipt=receipt) -> None:
            if receipt.delay_after_assign_ms is not None:
                at = sim.now + receipt.delay_after_assign_ms
            else:
                at = receipt.at_ms if receipt.at_ms is not None else sim.now
            sim.schedule_at(
                at,
                lambda r=receipt: _fire_stale_receipt(sim, bus, director, scenario, r),
                label="stale-receipt",
            )

        controller.assign_hooks.append(schedule)

    metrics.sample(0, source_store, target_store)
    sim.after_event.append(
        lambda: metrics.sample(sim.now, source_store, target_store)
    )

    controller.start()

    def _stop_when() -> bool:
        # End of run only when: source is freed, every injected stale receipt
        # was delivered/fenced, and the target continuation has accounted for
        # every logical record exactly once.
        stale_done = metrics.c["stale_epoch_receipts"] >= len(scenario.stale_receipts)
        return (
            controller.freed
            and stale_done
            and processor.account_complete()
        )

    sim.run(cfg.horizon_ms, stop_when=_stop_when)

    metrics.c["events_processed"] = sim.events_processed
    metrics.c["bus_sent"] = bus.sent
    metrics.c["bus_dropped"] = bus.dropped
    metrics.c["bus_duplicated"] = bus.duplicated

    result = RunResult(
        scenario=scenario,
        cfg=cfg,
        sim=sim,
        metrics=metrics,
        trace=trace,
        processor=processor,
        source_store=source_store,
        target_store=target_store,
        controller=controller,
        scheduler=scheduler,
        workdir=workdir,
        completed=controller.freed,
    )
    result.checks = verify_run(result)

    if owns_workdir and cfg.cleanup and not cfg.keep_dir:
        shutil.rmtree(workdir, ignore_errors=True)

    return result
