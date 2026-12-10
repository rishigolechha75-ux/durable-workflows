"""Command line interface.

    python -m dwf worker  --db dwf.db --app examples.orders [--seconds N]
    python -m dwf start   --db dwf.db order '{"order_id": "o1", "qty": 1, "amount": 10}'
    python -m dwf status  --db dwf.db <workflow-id>
    python -m dwf history --db dwf.db <workflow-id>
    python -m dwf signal  --db dwf.db <workflow-id> approve '{"ok": true}'
    python -m dwf serve   --db dwf.db --app examples.orders --port 8000
"""
from __future__ import annotations

import argparse
import importlib
import json
import logging
import sys
import threading

from .client import Client
from .store import Store
from .worker import Worker


def load_registry(app: str):
    """Import `module` (or `module:attr`) and return its Registry."""
    mod_name, _, attr = app.partition(":")
    mod = importlib.import_module(mod_name)
    return getattr(mod, attr or "registry")


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="dwf", description="durable workflow engine")
    p.add_argument("--db", default="dwf.db", help="engine SQLite database")
    sub = p.add_subparsers(dest="cmd", required=True)

    w = sub.add_parser("worker", help="run a worker process")
    w.add_argument("--app", required=True, help="module exposing `registry`")
    w.add_argument("--seconds", type=float, default=None, help="stop after N seconds")
    w.add_argument("--no-sticky", action="store_true", help="disable the replay cache")
    w.add_argument("--decision-lease", type=float, default=10.0)

    s = sub.add_parser("start", help="start a workflow")
    s.add_argument("type")
    s.add_argument("input", nargs="?", default="null")
    s.add_argument("--id", default=None)

    st = sub.add_parser("status", help="show a workflow")
    st.add_argument("id")
    h = sub.add_parser("history", help="print a workflow's event history")
    h.add_argument("id")

    sg = sub.add_parser("signal", help="send a signal")
    sg.add_argument("id")
    sg.add_argument("name")
    sg.add_argument("payload", nargs="?", default="null")

    sv = sub.add_parser("serve", help="HTTP API plus an embedded worker")
    sv.add_argument("--app", required=True)
    sv.add_argument("--host", default="127.0.0.1")
    sv.add_argument("--port", type=int, default=8000)

    args = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    store = Store(args.db)

    if args.cmd == "worker":
        worker = Worker(store, load_registry(args.app), sticky=not args.no_sticky,
                        decision_lease=args.decision_lease)
        stop = threading.Event()
        if args.seconds is not None:
            threading.Timer(args.seconds, stop.set).start()
        try:
            worker.run_forever(stop)
        except KeyboardInterrupt:
            pass
        print(json.dumps(dict(worker.stats)))
        return 0
    client = Client(store)
    if args.cmd == "start":
        print(client.start(args.type, json.loads(args.input), workflow_id=args.id))
    elif args.cmd == "status":
        wf = client.describe(args.id)
        if wf is None:
            print("not found", file=sys.stderr)
            return 1
        print(json.dumps(wf, indent=2))
    elif args.cmd == "history":
        for ev in client.history(args.id):
            print(f"{ev['seq']:>4} {ev['kind']:<20} {json.dumps(ev['data'])}")
    elif args.cmd == "signal":
        client.signal(args.id, args.name, json.loads(args.payload))
    elif args.cmd == "serve":
        import uvicorn

        from .api import create_app

        uvicorn.run(create_app(args.db, load_registry(args.app), embedded_worker=True),
                    host=args.host, port=args.port)
    return 0
