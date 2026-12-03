"""Deterministic virtual clock and event queue.

All timing in the simulation is virtual milliseconds; the real filesystem is
used for the segment protocol (temp file -> fsync -> atomic rename) but no
real sleeping happens.
"""

from __future__ import annotations

import heapq
import itertools
import random
from dataclasses import dataclass, field
from typing import Callable


@dataclass(order=True)
class Event:
    at: int
    seq: int
    fn: Callable[[], None] = field(compare=False)
    label: str = field(default="", compare=False)


class Sim:
    """Minimal deterministic event loop."""

    def __init__(self, rng: random.Random | None = None) -> None:
        self.now: int = 0
        self._heap: list[Event] = []
        self._seq = itertools.count()
        self.rng = rng or random.Random(0)
        self.stop_requested = False
        self.events_processed = 0
        #: callbacks invoked after every event (used for metric sampling)
        self.after_event: list[Callable[[], None]] = []

    def schedule_at(self, at_ms: int, fn: Callable[[], None], label: str = "") -> Event:
        at = max(0, int(at_ms))
        ev = Event(at=at, seq=next(self._seq), fn=fn, label=label)
        heapq.heappush(self._heap, ev)
        return ev

    def schedule_delay(self, delay_ms: int, fn: Callable[[], None], label: str = "") -> Event:
        return self.schedule_at(self.now + max(0, int(delay_ms)), fn, label)

    def stop(self) -> None:
        self.stop_requested = True

    def pending(self) -> int:
        return len(self._heap)

    def run(
        self,
        horizon_ms: int,
        stop_when: Callable[[], bool] | None = None,
    ) -> int:
        """Process events with ``at <= horizon_ms``. Returns final clock.

        Stops early when ``stop_requested`` is set or ``stop_when()`` returns
        true after an event (allows draining a bounded tail of injected events
        such as late stale receipts after the node has been freed).
        """
        while self._heap and not self.stop_requested:
            ev = heapq.heappop(self._heap)
            if ev.at > horizon_ms:
                # Outside the run horizon; put it back and stop.
                heapq.heappush(self._heap, ev)
                break
            self.now = ev.at
            self.events_processed += 1
            ev.fn()
            for hook in list(self.after_event):
                hook()
            if stop_when is not None and stop_when():
                break
        return self.now
