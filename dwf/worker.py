"""Worker: polls the store and runs decisions, activities and timers.

A worker is stateless as far as correctness goes: any number of workers (in
threads or separate processes) can share one database, and any of them can die
at any instant. The only in-memory state is the optional *sticky cache* of
suspended workflow generators, which is purely a performance optimisation.
"""
from __future__ import annotations

import json
import logging
import os
import socket
import threading
import time
from collections import Counter, OrderedDict
from dataclasses import dataclass
from typing import Any, Optional

from .clock import SystemClock
from .commands import ConflictError, NonDeterminismError, NonRetryableError, error_dict
from .faults import FaultInjector
from .registry import Registry
from .replay import Replayer
from .store import ActivityClaim, Store

log = logging.getLogger("dwf.worker")


@dataclass
class ActivityContext:
    """Passed as the first argument to every activity."""

    workflow_id: str
    cmd: int
    attempt: int
    name: str

    @property
    def idempotency_key(self) -> str:
        """Stable across retries of the same activity call: use it to dedupe side effects."""
        return f"{self.workflow_id}:{self.cmd}"


class Worker:
    def __init__(
        self,
        store: Store,
        registry: Registry,
        clock=None,
        worker_id: Optional[str] = None,
        sticky: bool = True,
        cache_size: int = 1000,
        decision_lease: float = 10.0,
        faults: Optional[FaultInjector] = None,
    ):
        self.store = store
        self.registry = registry
        self.clock = clock or SystemClock()
        self.worker_id = worker_id or f"{socket.gethostname()}:{os.getpid()}:{id(self):x}"
        self.sticky = sticky
        self.cache_size = cache_size
        self.decision_lease = decision_lease
        self.faults = faults or FaultInjector()
        self.cache: "OrderedDict[str, Replayer]" = OrderedDict()
        self.stats: Counter = Counter()

    # ---------------------------------------------------------------- decisions
    def process_decision(self) -> bool:
        now = self.clock.now()
        claim = self.store.claim_decision(now, self.decision_lease)
        if claim is None:
            return False
        fn = self.registry.workflows.get(claim.wf_type)
        if fn is None:
            self.store.release_decision(claim.wf_id, claim.token, retry_at=now + 5.0,
                                        error={"type": "UnknownWorkflow", "message": claim.wf_type})
            self.stats["unknown_workflow"] += 1
            return True
        rep = self.cache.pop(claim.wf_id, None) if self.sticky else None
        if rep is None:
            rep = Replayer(fn, claim.wf_id, claim.wf_type, self.clock.now)
            self.stats["cache_miss"] += 1
        else:
            self.stats["cache_hit"] += 1
        events = self.store.load_events(claim.wf_id, after_seq=rep.last_seq)
        self.stats["events_loaded"] += len(events)
        rep.apply(events)
        try:
            new_events = rep.advance()
        except Exception as exc:  # NonDeterminismError or a bug such as yielding a non-command
            log.error("cannot advance %s: %s", claim.wf_id, exc)
            self.stats["nondeterminism" if isinstance(exc, NonDeterminismError) else "decision_error"] += 1
            # Leave the workflow running but parked: fixed code can resume it.
            self.store.release_decision(claim.wf_id, claim.token, retry_at=now + 5.0, error=error_dict(exc))
            return True
        self.faults.hit("decision.before_commit")
        try:
            rep.last_seq = self.store.commit_decision(claim, rep.last_seq, new_events, now)
        except ConflictError:
            self.stats["conflict"] += 1
            self.store.release_decision(claim.wf_id, claim.token)
            return True  # replayer state is now ahead of the store: drop it
        except (TypeError, ValueError) as exc:  # arguments or result that JSON cannot encode
            log.error("cannot store decision for %s: %s", claim.wf_id, exc)
            self.stats["decision_error"] += 1
            self.store.release_decision(claim.wf_id, claim.token, retry_at=now + 5.0, error=error_dict(exc))
            return True
        self.stats["decisions"] += 1
        if self.sticky and not rep.done:
            self.cache[claim.wf_id] = rep
            while len(self.cache) > self.cache_size:
                self.cache.popitem(last=False)
        return True

    # --------------------------------------------------------------- activities
    def process_activity(self) -> bool:
        timeouts = self.store.final_timeouts
        claim = self.store.claim_activity(self.worker_id, self.clock.now())
        if claim is None:
            # Recording a final timeout wakes the workflow, so it counts as work done.
            return self.store.final_timeouts > timeouts
        self.faults.hit("activity.after_claim")
        self.stats["activity_attempts"] += 1
        self._run_activity(claim)
        return True

    def _run_activity(self, claim: ActivityClaim) -> None:
        fn = self.registry.activities.get(claim.name)
        actx = ActivityContext(claim.wf_id, claim.cmd, claim.attempt, claim.name)
        try:
            if fn is None:
                raise NonRetryableError(f"unknown activity {claim.name!r}")
            result: Any = fn(actx, *claim.args)
        except NonRetryableError as exc:
            self.store.fail_activity(claim, error_dict(exc), retryable=False, now=self.clock.now())
            self.stats["activity_errors"] += 1
            return
        except Exception as exc:
            self.store.fail_activity(claim, error_dict(exc), retryable=True, now=self.clock.now())
            self.stats["activity_errors"] += 1
            return
        self.faults.hit("activity.after_execute")
        try:
            json.dumps(result)
        except (TypeError, ValueError) as exc:
            # The side effect already happened: a retry would only repeat it.
            error = {"type": type(exc).__name__, "message": f"activity result is not JSON serialisable: {exc}"}
            self.store.fail_activity(claim, error, retryable=False, now=self.clock.now())
            self.stats["activity_errors"] += 1
            return
        if not self.store.complete_activity(claim, result, self.clock.now()):
            self.stats["stale_completion"] += 1

    # ------------------------------------------------------------------ timers
    def process_timers(self) -> bool:
        return self.store.fire_due_timers(self.clock.now(),
                                          before_commit=lambda: self.faults.hit("timer.before_fire")) > 0

    # -------------------------------------------------------------------- loop
    def tick(self) -> bool:
        """One round of work. Returns True if anything was done."""
        did = self.process_timers()
        did = self.process_decision() or did
        did = self.process_activity() or did
        return did

    def run_until_idle(self, max_ticks: int = 100_000) -> int:
        """Tick until there is nothing runnable *right now* (used by tests/benchmarks)."""
        for i in range(max_ticks):
            if not self.tick():
                return i
        raise RuntimeError("worker did not become idle")

    def run_forever(self, stop: Optional[threading.Event] = None, idle_sleep: float = 0.01) -> None:
        stop = stop or threading.Event()
        while not stop.is_set():
            if not self.tick():
                time.sleep(idle_sleep)
