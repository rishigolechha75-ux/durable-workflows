"""Deterministic crash injection.

The worker calls `faults.hit(point)` at every place where a real process could
die between two durable steps. A FaultInjector configured with
`crash_at=("activity.after_execute", 3)` raises SimulatedCrash the 3rd time that
point is reached. Running a workflow once with `record_only=True` tells us how
often each point is hit, which lets the benchmark enumerate *every* crash
position instead of sampling a few.
"""
from __future__ import annotations

from collections import Counter
from typing import Optional, Tuple

from .commands import SimulatedCrash

CRASH_POINTS = (
    "decision.before_commit",   # workflow code ran, new events not yet stored
    "activity.after_claim",     # attempt leased, activity not started
    "activity.after_execute",   # side effect happened, result not yet stored
    "timer.before_fire",        # timer due, TimerFired not yet stored
)


class FaultInjector:
    def __init__(self, crash_at: Optional[Tuple[str, int]] = None):
        self.crash_at = crash_at
        self.hits: Counter = Counter()
        self.fired = False

    def hit(self, point: str) -> None:
        self.hits[point] += 1
        if (
            not self.fired
            and self.crash_at is not None
            and self.crash_at[0] == point
            and self.crash_at[1] == self.hits[point]
        ):
            self.fired = True
            raise SimulatedCrash(point, self.hits[point])


class RandomFaultInjector(FaultInjector):
    """Crash with probability `p` at every hit, at most `max_crashes` times in total.

    The same instance is shared by successive "processes" in a fuzz run so the
    crash budget spans restarts.
    """

    def __init__(self, seed: int, p: float, max_crashes: int = 3):
        super().__init__(None)
        import random

        self.rng = random.Random(seed)
        self.p = p
        self.max_crashes = max_crashes
        self.crashes = 0

    def hit(self, point: str) -> None:
        self.hits[point] += 1
        if self.crashes < self.max_crashes and self.rng.random() < self.p:
            self.crashes += 1
            raise SimulatedCrash(point, self.hits[point])
