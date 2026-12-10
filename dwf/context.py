"""The `ctx` object handed to workflow code.

Every method returns a command; nothing here performs I/O. Workflow code must
`yield` the command to get its result, e.g.::

    def transfer(ctx, req):
        tx = yield ctx.uuid()
        yield ctx.activity("debit", req["from"], req["amount"], tx)
        yield ctx.sleep(5)
        ...
"""
from __future__ import annotations

import random
import uuid
from typing import Any, Callable, Optional

from .commands import (
    ActivityCmd,
    Command,
    GatherCmd,
    RetryPolicy,
    SideEffectCmd,
    SignalCmd,
    TimerCmd,
)


class WorkflowContext:
    def __init__(self, workflow_id: str, workflow_type: str, clock_now: Callable[[], float]):
        self.workflow_id = workflow_id
        self.workflow_type = workflow_type
        self._clock_now = clock_now
        #: True while the replayer is re-executing already-recorded history.
        self.is_replaying = False

    def activity(
        self,
        name: str,
        *args: Any,
        retry: Optional[RetryPolicy] = None,
        timeout: float = 30.0,
    ) -> ActivityCmd:
        """Run activity `name(*args)` at least once; result is durably recorded."""
        return ActivityCmd(name=name, args=list(args), retry=retry or RetryPolicy(), timeout=timeout)

    def sleep(self, seconds: float) -> TimerCmd:
        """Durable timer: survives worker restarts."""
        return TimerCmd(seconds=float(seconds))

    def wait_signal(self, name: str) -> SignalCmd:
        """Block until an external signal called `name` arrives; returns its payload."""
        return SignalCmd(name=name)

    def side_effect(self, label: str, fn: Callable[[], Any]) -> SideEffectCmd:
        """Run a small non-deterministic function once and record its result."""
        return SideEffectCmd(label=label, fn=fn)

    def now(self) -> SideEffectCmd:
        return SideEffectCmd(label="now", fn=self._clock_now)

    def random(self) -> SideEffectCmd:
        return SideEffectCmd(label="random", fn=random.random)

    def uuid(self) -> SideEffectCmd:
        return SideEffectCmd(label="uuid", fn=lambda: str(uuid.uuid4()))

    def gather(self, *cmds: Command) -> GatherCmd:
        """Run several commands concurrently; returns their results as a list."""
        for c in cmds:
            if isinstance(c, GatherCmd):
                raise TypeError("nested gather is not supported")
        return GatherCmd(children=list(cmds))
