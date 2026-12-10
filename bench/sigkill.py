"""Real-process chaos test and throughput benchmark.

Starts N order workflows, runs W worker *processes* (`python -m dwf worker`)
against one SQLite database, and optionally SIGKILLs a random worker every
`kill_every` seconds, replacing it immediately. SIGKILL cannot be caught, so a
worker can die anywhere: mid-transaction, mid-activity, between an external
effect and recording it. At the end we audit the external ledger.

Run:  python -m bench.sigkill [--workflows 300]   (writes reports/sigkill.json)
"""
from __future__ import annotations

import argparse
import json
import os
import random
import signal
import subprocess
import sys
import tempfile
import time
from collections import Counter
from pathlib import Path

from dwf import Client, Store
from examples.ledger import Ledger

EXPECTED = Counter({"reserve": 1, "charge": 1, "ship": 1})


def spawn(db: str, env: dict) -> subprocess.Popen:
    return subprocess.Popen(
        [sys.executable, "-m", "dwf", "--db", db, "worker", "--app", "examples.orders", "--decision-lease", "1"],
        env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )


def run(n_workflows: int, n_procs: int, kill_every: float, seed: int = 0, timeout: float = 600) -> dict:
    rng = random.Random(seed)
    with tempfile.TemporaryDirectory() as tmp:
        db, ledger_path = os.path.join(tmp, "engine.db"), os.path.join(tmp, "ledger.db")
        env = dict(os.environ, DWF_LEDGER=ledger_path, DWF_LEDGER_DEDUPE="1",
                   PYTHONPATH=str(Path(__file__).resolve().parents[1]))
        store = Store(db)
        ledger = Ledger(ledger_path, dedupe=True)
        client = Client(store)
        ids = [client.start("order", {"order_id": f"o{i}", "qty": 1, "amount": 10, "delay": 0.05,
                                      "activity_timeout": 1.0}) for i in range(n_workflows)]
        procs = [spawn(db, env) for _ in range(n_procs)]
        kills = 0
        t0 = time.time()
        next_kill = t0 + kill_every if kill_every > 0 else float("inf")
        try:
            while True:
                counts = store.count_by_status()
                if counts.get("running", 0) == 0:
                    break
                if time.time() - t0 > timeout:
                    raise TimeoutError(f"not finished after {timeout}s: {counts}")
                if time.time() >= next_kill:
                    victim = rng.randrange(len(procs))
                    procs[victim].send_signal(signal.SIGKILL)
                    procs[victim].wait()
                    procs[victim] = spawn(db, env)
                    kills += 1
                    next_kill += kill_every
                time.sleep(0.01)
            elapsed = time.time() - t0
        finally:
            for p in procs:
                p.kill()
                p.wait()
        dup = lost = correct = 0
        for wf in ids:
            row = store.get_workflow(wf)
            got = Counter(k for k, _, _ in ledger.effects(wf))
            d, l = sum((got - EXPECTED).values()), sum((EXPECTED - got).values())
            dup, lost = dup + d, lost + l
            correct += row["status"] == "completed" and row["result"]["status"] == "shipped" and d == 0 and l == 0
        n_events = store.conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]
        return {
            "workflows": n_workflows, "worker_processes": n_procs, "kill_every_s": kill_every,
            "sigkills": kills, "elapsed_s": round(elapsed, 3),
            "workflows_per_s": round(n_workflows / elapsed, 2),
            "workflows_correct": correct, "duplicate_effects": dup, "lost_effects": lost,
            "raw_activity_calls": ledger.call_count(), "effects": len(ledger.effects()),
            "events": n_events,
        }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--workflows", type=int, default=2000)
    ap.add_argument("--out", default="reports/sigkill.json")
    args = ap.parse_args()
    configs = [(1, 0.0), (2, 0.0), (4, 0.0), (4, 0.1)]
    results = []
    for procs, kill in configs:
        r = run(args.workflows, procs, kill)
        print(json.dumps(r))
        results.append(r)
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text(json.dumps({
        "workflow": "order saga, 3 activities + 50 ms durable timer each",
        "machine": "Apple M5 laptop, SQLite WAL synchronous=FULL, Python 3.11",
        "results": results,
    }, indent=2))


if __name__ == "__main__":
    main()
