"""Deterministic replay of workflow code against its event history.

The replayer is the heart of durable execution. Given the recorded history of
a workflow it re-runs the workflow generator from the beginning, feeding each
yielded command the result recorded for it. When the generator yields a
command that has no recorded result the replayer stops ("blocks") and returns
the new events that must be appended: e.g. "ActivityScheduled #3".

Commands are numbered in the order the workflow yields them (the *command
index*, `cmd`). The command index is what ties a result in the history to the
line of workflow code that asked for it, so workflow code must yield the same
commands in the same order on every replay. If it doesn't, we raise
NonDeterminismError instead of silently returning the wrong result.

A Replayer can be kept alive between decisions ("sticky" execution): the
generator stays suspended at the blocking command and only the events that
arrived since the last decision have to be applied. Without the cache every
decision replays the full history, which costs O(history) per decision.
"""
from __future__ import annotations

import json
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

from .commands import (
    ActivityCmd,
    ActivityFailure,
    Command,
    GatherCmd,
    NonDeterminismError,
    Resolution,
    SideEffectCmd,
    SignalCmd,
    TimerCmd,
    error_dict,
)
from .context import WorkflowContext

# (kind, data) pairs the replayer asks the store to append.
NewEvent = Tuple[str, dict]

SCHEDULING_EVENTS = {
    "ActivityScheduled": "activity",
    "TimerStarted": "timer",
    "SignalWaitStarted": "signal",
    "SideEffectRecorded": "side_effect",
}


class Replayer:
    def __init__(
        self,
        fn: Callable,
        workflow_id: str,
        workflow_type: str,
        clock_now: Callable[[], float],
    ):
        self.fn = fn
        self.clock_now = clock_now
        self.ctx = WorkflowContext(workflow_id, workflow_type, clock_now)
        self.input: Any = None
        self.started = False
        self.gen = None
        self.next_cmd = 0
        # cmd -> signature recorded in history for that command
        self.scheduled: Dict[int, dict] = {}
        # cmd -> resolution (result or error)
        self.resolutions: Dict[int, Resolution] = {}
        # signals received but not yet consumed: list of (seq, name, payload)
        self.inbox: List[Tuple[int, str, Any]] = []
        self.consumed_signals: set = set()
        self.last_seq = 0
        self.done = False
        # what the generator is currently blocked on: (command, [cmd indices])
        self._waiting: Optional[Tuple[Command, List[int]]] = None
        self._send: Any = None
        self._throw: Optional[BaseException] = None

    # ------------------------------------------------------------------ history
    def apply(self, events: Iterable[dict]) -> None:
        """Index events (dicts with seq, kind, data) loaded from the store."""
        for ev in events:
            seq, kind, data = ev["seq"], ev["kind"], ev["data"]
            if seq <= self.last_seq:
                continue
            self.last_seq = seq
            if kind == "WorkflowStarted":
                self.input = data.get("input")
                self.started = True
            elif kind in SCHEDULING_EVENTS:
                self.scheduled[data["cmd"]] = data["sig"]
                if kind == "SideEffectRecorded":
                    self.resolutions[data["cmd"]] = Resolution(True, data["value"])
            elif kind == "ActivityCompleted":
                self.resolutions[data["cmd"]] = Resolution(True, data["result"])
            elif kind == "ActivityFailed":
                self.resolutions[data["cmd"]] = Resolution(False, error=data)
            elif kind == "TimerFired":
                self.resolutions[data["cmd"]] = Resolution(True, None)
            elif kind == "SignalReceived":
                self.inbox.append((seq, data["name"], data.get("payload")))
            elif kind == "SignalConsumed":
                self.consumed_signals.add(data["signal_seq"])
                self.resolutions[data["cmd"]] = Resolution(True, data.get("payload"))
            elif kind in ("WorkflowCompleted", "WorkflowFailed"):
                self.done = True

    # ------------------------------------------------------------------ driving
    def advance(self) -> List[NewEvent]:
        """Run the workflow as far as possible. Returns events to append."""
        if not self.started:
            raise RuntimeError("history has no WorkflowStarted event")
        out: List[NewEvent] = []
        if self.done:
            return out
        if self.gen is None:
            self.gen = self.fn(self.ctx, self.input)
            if not hasattr(self.gen, "send"):
                # plain function with no yields: completes immediately
                out.append(("WorkflowCompleted", {"result": self.gen}))
                self.done = True
                return out
        while True:
            if self._waiting is None:
                self.ctx.is_replaying = self.next_cmd in self.scheduled
                try:
                    if self._throw is not None:
                        exc, self._throw = self._throw, None
                        cmd = self.gen.throw(exc)
                    else:
                        val, self._send = self._send, None
                        cmd = self.gen.send(val)
                except StopIteration as stop:
                    out.append(("WorkflowCompleted", {"result": stop.value}))
                    self.done = True
                    return out
                except NonDeterminismError:
                    raise
                except Exception as exc:  # workflow code raised
                    out.append(("WorkflowFailed", {"error": error_dict(exc)}))
                    self.done = True
                    return out
                self._waiting = (cmd, self._register(cmd, out))
            cmd, indices = self._waiting
            res = self._resolve(cmd, indices, out)
            if res is None:
                return out  # blocked: wait for more history
            self._waiting = None
            if res.ok:
                self._send = res.value
            else:
                self._throw = res.error  # an exception instance

    def _register(self, cmd: Any, out: List[NewEvent]) -> List[int]:
        """Assign command indices; emit scheduling events for new commands."""
        if isinstance(cmd, GatherCmd):
            return [self._register_leaf(c, out) for c in cmd.children]
        return [self._register_leaf(cmd, out)]

    def _register_leaf(self, cmd: Any, out: List[NewEvent]) -> int:
        if not isinstance(cmd, (ActivityCmd, TimerCmd, SignalCmd, SideEffectCmd)):
            raise TypeError(f"workflow yielded {cmd!r}; yield a ctx.* command")
        idx = self.next_cmd
        self.next_cmd += 1
        sig = cmd.signature()
        if idx in self.scheduled:
            if self.scheduled[idx] != sig:
                raise NonDeterminismError(
                    f"command #{idx}: history has {self.scheduled[idx]}, code yielded {sig}"
                )
            return idx
        # new command: schedule it
        self.scheduled[idx] = sig
        if isinstance(cmd, ActivityCmd):
            out.append(("ActivityScheduled", {
                "cmd": idx, "sig": sig, "name": cmd.name, "args": cmd.args,
                "retry": cmd.retry.to_dict(), "timeout": cmd.timeout,
            }))
        elif isinstance(cmd, TimerCmd):
            out.append(("TimerStarted", {
                "cmd": idx, "sig": sig, "fire_at": self.clock_now() + cmd.seconds,
            }))
        elif isinstance(cmd, SignalCmd):
            out.append(("SignalWaitStarted", {"cmd": idx, "sig": sig, "name": cmd.name}))
        else:  # side effect: evaluate exactly once, now
            # Round-trip through JSON so the live run sees exactly what a replay will see
            # (tuples become lists, integer dict keys become strings).
            value = json.loads(json.dumps(cmd.fn()))
            self.resolutions[idx] = Resolution(True, value)
            out.append(("SideEffectRecorded", {"cmd": idx, "sig": sig, "value": value}))
        return idx

    def _resolve_leaf(self, cmd: Any, idx: int, out: List[NewEvent]) -> Optional[Resolution]:
        if idx in self.resolutions:
            return self.resolutions[idx]
        if isinstance(cmd, SignalCmd):
            for seq, name, payload in self.inbox:
                if name == cmd.name and seq not in self.consumed_signals:
                    self.consumed_signals.add(seq)
                    res = Resolution(True, payload)
                    self.resolutions[idx] = res
                    out.append(("SignalConsumed", {"cmd": idx, "signal_seq": seq, "payload": payload}))
                    return res
        return None

    def _resolve(self, cmd: Any, indices: List[int], out: List[NewEvent]) -> Optional[Resolution]:
        children = cmd.children if isinstance(cmd, GatherCmd) else [cmd]
        results = [self._resolve_leaf(c, i, out) for c, i in zip(children, indices)]
        if any(r is None for r in results):
            return None
        for c, r in zip(children, results):
            if not r.ok:
                return Resolution(False, error=self._to_exception(c, r.error))
        if isinstance(cmd, GatherCmd):
            return Resolution(True, [r.value for r in results])
        return results[0]

    @staticmethod
    def _to_exception(cmd: Any, err: dict) -> BaseException:
        if isinstance(err, BaseException):
            return err
        return ActivityFailure(
            getattr(cmd, "name", "?"), err.get("error", {}).get("message", ""), err.get("attempts", 0)
        )
