"""FastAPI HTTP front end.

Endpoints:
    POST /workflows                      start (idempotent when `id` is given)
    GET  /workflows/{id}                 status and result
    GET  /workflows/{id}/history         full event history
    POST /workflows/{id}/signals/{name}  deliver a signal
    GET  /stats                          workflow counts by status
"""
from __future__ import annotations

import threading
from contextlib import asynccontextmanager
from typing import Any, Optional

from fastapi import Body, FastAPI, HTTPException
from pydantic import BaseModel

from .client import Client
from .registry import Registry
from .store import Store
from .worker import Worker


class StartRequest(BaseModel):
    type: str
    input: Any = None
    id: Optional[str] = None


def create_app(db_path: str, registry: Registry, embedded_worker: bool = False) -> FastAPI:
    stop = threading.Event()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        thread = None
        if embedded_worker:
            worker = Worker(Store(db_path), registry)
            thread = threading.Thread(target=worker.run_forever, args=(stop,), daemon=True)
            thread.start()
        yield
        stop.set()
        if thread is not None:
            thread.join(timeout=5)

    app = FastAPI(title="dwf", version="0.1.0", lifespan=lifespan)
    local = threading.local()

    def client() -> Client:
        # sqlite connections are per-thread; FastAPI runs sync handlers in a pool
        if not hasattr(local, "client"):
            local.client = Client(Store(db_path))
        return local.client

    @app.post("/workflows", status_code=201)
    def start(req: StartRequest) -> dict:
        if req.type not in registry.workflows:
            raise HTTPException(400, f"unknown workflow type {req.type!r}")
        wf_id = client().start(req.type, req.input, workflow_id=req.id)
        return {"id": wf_id}

    @app.get("/workflows/{wf_id}")
    def describe(wf_id: str) -> dict:
        wf = client().describe(wf_id)
        if wf is None:
            raise HTTPException(404, "workflow not found")
        return wf

    @app.get("/workflows/{wf_id}/history")
    def history(wf_id: str) -> list:
        if client().describe(wf_id) is None:
            raise HTTPException(404, "workflow not found")
        return client().history(wf_id)

    @app.post("/workflows/{wf_id}/signals/{name}", status_code=202)
    def signal(wf_id: str, name: str, payload: Any = Body(default=None)) -> dict:
        try:
            client().signal(wf_id, name, payload)
        except KeyError:
            raise HTTPException(404, "workflow not found")
        except ValueError as exc:
            raise HTTPException(409, str(exc))
        return {"ok": True}

    @app.get("/stats")
    def stats() -> dict:
        return client().store.count_by_status()

    return app
