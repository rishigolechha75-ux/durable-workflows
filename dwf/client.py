"""Client API used by applications to start, signal and inspect workflows."""
from __future__ import annotations

import time
import uuid
from typing import Any, Optional

from .clock import SystemClock
from .store import Store


class Client:
    def __init__(self, store: Store, clock=None):
        self.store = store
        self.clock = clock or SystemClock()

    def start(self, wf_type: str, input: Any = None, workflow_id: Optional[str] = None) -> str:
        """Start a workflow. Starting an existing id is a no-op (idempotent start)."""
        wf_id = workflow_id or f"{wf_type}-{uuid.uuid4().hex[:12]}"
        self.store.start_workflow(wf_id, wf_type, input, self.clock.now())
        return wf_id

    def signal(self, workflow_id: str, name: str, payload: Any = None) -> None:
        self.store.signal(workflow_id, name, payload, self.clock.now())

    def describe(self, workflow_id: str) -> Optional[dict]:
        return self.store.get_workflow(workflow_id)

    def history(self, workflow_id: str) -> list:
        return self.store.load_events(workflow_id)

    def wait(self, workflow_id: str, timeout: float = 30.0, poll: float = 0.02) -> dict:
        """Block (wall-clock) until the workflow finishes; returns its row."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            wf = self.describe(workflow_id)
            if wf and wf["status"] != "running":
                return wf
            time.sleep(poll)
        raise TimeoutError(workflow_id)
