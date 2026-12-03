"""In-process message bus modeling a lossy, delayed, duplicating network."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable

from .model import new_id
from .sim import Sim


@dataclass
class Msg:
    kind: str
    src: str
    dst: str
    epoch: int
    sent_at: int
    msg_id: str = field(default_factory=lambda: new_id("msg"))
    payload: dict = field(default_factory=dict)


Handler = Callable[[Msg], None]


class Bus:
    def __init__(self, sim: Sim, cfg: object, rng) -> None:
        self.sim = sim
        self.cfg = cfg
        self.rng = rng
        self.handlers: dict[str, Handler] = {}
        self.sent = 0
        self.delivered = 0
        self.dropped = 0
        self.duplicated = 0

    def send(
        self,
        msg: Msg,
        *,
        drop: bool = False,
        duplicate: bool = False,
        delay_ms: int | None = None,
    ) -> None:
        self.sent += 1
        drop_prob = float(getattr(self.cfg, "msg_drop_prob", 0.0))
        dup_prob = float(getattr(self.cfg, "msg_duplicate_prob", 0.0))

        if drop or (drop_prob > 0 and self.rng.random() < drop_prob):
            self.dropped += 1
            return

        if delay_ms is None:
            latency = int(getattr(self.cfg, "msg_latency_ms", 4))
            jitter = int(getattr(self.cfg, "msg_jitter_ms", 0))
            delay_ms = latency + (self.rng.randint(0, jitter) if jitter else 0)

        self.sim.schedule_delay(
            delay_ms, lambda m=msg: self._deliver(m), label=f"bus:{msg.kind}"
        )

        if duplicate or (dup_prob > 0 and self.rng.random() < dup_prob):
            self.duplicated += 1
            extra = int(getattr(self.cfg, "msg_latency_ms", 4)) + 1
            self.sim.schedule_delay(
                delay_ms + extra,
                lambda m=msg: self._deliver(m),
                label=f"bus-dup:{msg.kind}",
            )

    def _deliver(self, msg: Msg) -> None:
        self.delivered += 1
        handler = self.handlers.get(msg.dst)
        if handler is None:
            raise RuntimeError(f"Bus: no handler registered for destination {msg.dst!r} ({msg.kind})")
        handler(msg)
