"""Commands a workflow yields, plus the error types the engine raises.

A workflow is a generator function. Every interaction with the outside world
(running an activity, sleeping, waiting for a signal, reading the clock) is
expressed as a command object that the workflow *yields*. The engine decides
whether the command was already resolved in the recorded history (replay) or
whether it is new and must be scheduled.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Any, Callable, List, Optional


def stable_hash(obj: Any) -> str:
    """Short, order-independent hash of a JSON-serialisable value."""
    raw = json.dumps(obj, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(raw.encode()).hexdigest()[:16]


@dataclass(frozen=True)
class RetryPolicy:
    """Exponential backoff retry policy for activities.

    delay(attempt) = min(initial * coefficient ** (attempt - 1), maximum)
    """

    max_attempts: int = 5
    initial: float = 0.1
    coefficient: float = 2.0
    maximum: float = 10.0

    def delay(self, attempt: int) -> float:
        return min(self.initial * self.coefficient ** max(attempt - 1, 0), self.maximum)

    def to_dict(self) -> dict:
        return {
            "max_attempts": self.max_attempts,
            "initial": self.initial,
            "coefficient": self.coefficient,
            "maximum": self.maximum,
        }

    @classmethod
    def from_dict(cls, d: dict) -> "RetryPolicy":
        return cls(**d)


class Command:
    """Base class for everything a workflow can yield."""

    kind = "command"


@dataclass
class ActivityCmd(Command):
    name: str
    args: list
    retry: RetryPolicy = field(default_factory=RetryPolicy)
    timeout: float = 30.0
    kind = "activity"

    def signature(self) -> dict:
        return {"kind": self.kind, "name": self.name, "args": stable_hash(self.args)}


@dataclass
class TimerCmd(Command):
    seconds: float
    kind = "timer"

    def signature(self) -> dict:
        return {"kind": self.kind, "seconds": self.seconds}


@dataclass
class SignalCmd(Command):
    name: str
    kind = "signal"

    def signature(self) -> dict:
        return {"kind": self.kind, "name": self.name}


@dataclass
class SideEffectCmd(Command):
    label: str
    fn: Callable[[], Any]
    kind = "side_effect"

    def signature(self) -> dict:
        return {"kind": self.kind, "label": self.label}


@dataclass
class GatherCmd(Command):
    children: List[Command]
    kind = "gather"


class WorkflowError(Exception):
    """Base class for errors surfaced to workflow code."""


class ActivityFailure(WorkflowError):
    """Raised inside a workflow when an activity exhausted its retries."""

    def __init__(self, name: str, message: str, attempts: int):
        super().__init__(f"activity {name!r} failed after {attempts} attempt(s): {message}")
        self.activity = name
        self.message = message
        self.attempts = attempts


class NonRetryableError(Exception):
    """Raise from an activity to fail it immediately without further retries."""


class NonDeterminismError(Exception):
    """Workflow code produced a different command sequence than its history."""


class ConflictError(Exception):
    """Optimistic-concurrency check failed (someone else appended first)."""


class SimulatedCrash(BaseException):
    """Injected crash. BaseException so ordinary `except Exception` won't swallow it."""

    def __init__(self, point: str, occurrence: int):
        super().__init__(f"simulated crash at {point}#{occurrence}")
        self.point = point
        self.occurrence = occurrence


def error_dict(exc: BaseException) -> dict:
    return {"type": type(exc).__name__, "message": str(exc)}


@dataclass
class Resolution:
    ok: bool
    value: Any = None
    error: Optional[dict] = None
