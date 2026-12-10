"""Name -> function registries for workflows and activities."""
from __future__ import annotations

from typing import Callable, Dict, Optional


class Registry:
    def __init__(self) -> None:
        self.workflows: Dict[str, Callable] = {}
        self.activities: Dict[str, Callable] = {}

    def workflow(self, fn: Optional[Callable] = None, *, name: Optional[str] = None):
        """Decorator: register a generator function `fn(ctx, input)` as a workflow."""
        def deco(f: Callable) -> Callable:
            self.workflows[name or f.__name__] = f
            return f
        return deco(fn) if fn is not None else deco

    def activity(self, fn: Optional[Callable] = None, *, name: Optional[str] = None):
        """Decorator: register `fn(actx, *args)` as an activity."""
        def deco(f: Callable) -> Callable:
            self.activities[name or f.__name__] = f
            return f
        return deco(fn) if fn is not None else deco
