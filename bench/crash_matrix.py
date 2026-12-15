"""Exhaustive crash-point evaluation: the engine vs three hand-rolled baselines.

For every place a process can die between two durable steps we run the order
saga once with a crash injected exactly there, restart a fresh worker (empty
memory), and check the outcome against the external ledger:

* completed   - the workflow finished with the correct result
* duplicates  - business effects applied more than once (double charge, ...)
* lost        - expected effects that never happened

Approaches compared (same 3-step order: reserve -> charge -> ship):

1. restart        - plain script, rerun from the top after a crash
2. checkpoint     - script that stores "last completed step" in SQLite after
                    each step and resumes after it (the usual hand-rolled fix)
3. checkpoint+idem - the checkpoint script, with each effect deduplicated by the ledger
4. engine         - this engine, activities NOT deduplicated (at-least-once)
5. engine+idem    - this engine, activities dedupe on ActivityContext.idempotency_key

Run:  python -m bench.crash_matrix   (writes reports/crash_matrix.json)
"""
from __future__ import annotations

import json
import sqlite3
import tempfile
from collections import Counter
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from dwf import Client, FakeClock, FaultInjector, SimulatedCrash, Store, Worker
from dwf.faults import RandomFaultInjector
from examples.ledger import Ledger, set_ledger
from examples.orders import registry

ORDER = {"order_id": "o1", "qty": 2, "amount": 500, "delay": 5.0}
EXPECTED = {
    "shipped": Counter({"reserve": 1, "charge": 1, "ship": 1}),
    "compensated": Counter({"reserve": 1, "charge": 1, "refund": 1, "release": 1}),
}


# ---------------------------------------------------------------- the engine
def drain(store: Store, clock: FakeClock, worker: Worker, rounds: int = 200) -> None:
    for _ in range(rounds):
        worker.run_until_idle()
        nxt = store.next_wakeup()
        if nxt is None:
            return
        clock.advance(max(0.001, nxt - clock.now() + 0.001))


def run_engine(workdir: Path, crash_at: Optional[Tuple[str, int]], dedupe: bool, variant: str,
               sticky: bool = True) -> dict:
    """One scenario. Returns hits (when crash_at is None) and outcome counters."""
    workdir.mkdir(parents=True, exist_ok=True)
    clock = FakeClock()
    store = Store(str(workdir / "engine.db"))
    ledger = Ledger(str(workdir / "ledger.db"), dedupe=dedupe)
    set_ledger(ledger)
    req = dict(ORDER, address="nowhere") if variant == "compensated" else dict(ORDER)
    wf = Client(store, clock).start("order", req, workflow_id="wf")
    faults = FaultInjector(crash_at)
    crashed = False
    try:
        drain(store, clock, Worker(Store(store.path), registry, clock=clock, faults=faults, sticky=sticky))
    except SimulatedCrash:
        crashed = True
        # the process is gone: a brand-new worker (empty cache) takes over
        drain(store, clock, Worker(Store(store.path), registry, clock=clock, sticky=sticky))
    row = store.get_workflow(wf)
    got = Counter(k for k, _, _ in ledger.effects(wf))
    exp = EXPECTED[variant]
    out = {
        "crashed": crashed,
        "completed": row["status"] == "completed" and row["result"]["status"] == variant,
        "duplicates": sum((got - exp).values()),
        "lost": sum((exp - got).values()),
        "calls": ledger.call_count(),
        "hits": dict(faults.hits),
    }
    set_ledger(None)
    return out


def engine_scenarios(base: Path, variant: str) -> List[Tuple[str, int]]:
    probe = run_engine(base / f"probe-{variant}", None, True, variant)
    assert probe["completed"], "baseline run without crashes must succeed"
    return [(p, k) for p, n in sorted(probe["hits"].items()) for k in range(1, n + 1)]


def run_engine_fuzz(workdir: Path, seed: int, dedupe: bool, n_workflows: int = 5,
                    p: float = 0.08, max_crashes: int = 4) -> dict:
    """Several workflows, random crashes (possibly several, at any point), restart until done."""
    workdir.mkdir(parents=True, exist_ok=True)
    clock = FakeClock()
    store = Store(str(workdir / "engine.db"))
    ledger = Ledger(str(workdir / "ledger.db"), dedupe=dedupe)
    set_ledger(ledger)
    client = Client(store, clock)
    variants = {}
    for i in range(n_workflows):
        variant = "compensated" if (seed + i) % 3 == 0 else "shipped"
        req = dict(ORDER, order_id=f"o{i}")
        if variant == "compensated":
            req["address"] = "nowhere"
        variants[client.start("order", req, workflow_id=f"wf{i}")] = variant
    faults = RandomFaultInjector(seed, p, max_crashes)
    restarts = 0
    while True:
        try:
            drain(store, clock, Worker(Store(store.path), registry, clock=clock, faults=faults))
            break
        except SimulatedCrash:
            restarts += 1
    dup = lost = ok = 0
    for wf, variant in variants.items():
        row = store.get_workflow(wf)
        got = Counter(k for k, _, _ in ledger.effects(wf))
        exp = EXPECTED[variant]
        d, l = sum((got - exp).values()), sum((exp - got).values())
        dup, lost = dup + d, lost + l
        ok += row["status"] == "completed" and row["result"]["status"] == variant and d == 0 and l == 0
    set_ledger(None)
    return {"restarts": restarts, "duplicates": dup, "lost": lost, "workflows_correct": ok,
            "workflows": n_workflows}


# ------------------------------------------------------------- the baselines
STEPS = [("reserve", 2), ("charge", 500), ("ship", 1)]


class Crash(Exception):
    pass


def run_script(workdir: Path, crash: Optional[Tuple[int, str]], checkpoint: bool, dedupe: bool = False) -> dict:
    """Linear script, optionally with a step checkpoint. crash=(step, where)."""
    workdir.mkdir(parents=True, exist_ok=True)
    ledger = Ledger(str(workdir / "ledger.db"), dedupe=dedupe)
    ck = sqlite3.connect(str(workdir / "ck.db"), isolation_level=None)
    ck.execute("CREATE TABLE IF NOT EXISTS ck (id INTEGER PRIMARY KEY, done INTEGER)")
    ck.execute("INSERT OR IGNORE INTO ck VALUES (1, -1)")

    def attempt(inject: bool) -> None:
        start = ck.execute("SELECT done FROM ck").fetchone()[0] + 1 if checkpoint else 0
        for i in range(start, len(STEPS)):
            kind, amount = STEPS[i]
            if inject and crash == (i, "before_effect"):
                raise Crash
            ledger.apply(kind, "wf", amount, f"wf:{i}")
            if inject and crash == (i, "after_effect"):
                raise Crash
            if checkpoint:
                ck.execute("UPDATE ck SET done=?", (i,))
                if inject and crash == (i, "after_checkpoint"):
                    raise Crash

    try:
        attempt(inject=True)
    except Crash:
        attempt(inject=False)  # restarted process
    got = Counter(k for k, _, _ in ledger.effects("wf"))
    exp = EXPECTED["shipped"]
    return {"completed": True, "duplicates": sum((got - exp).values()), "lost": sum((exp - got).values()),
            "calls": ledger.call_count()}


def script_scenarios(checkpoint: bool) -> List[Tuple[int, str]]:
    wheres = ["before_effect", "after_effect"] + (["after_checkpoint"] if checkpoint else [])
    return [(i, w) for i in range(len(STEPS)) for w in wheres]


# ---------------------------------------------------------------- reporting
def summarise(results: List[dict]) -> dict:
    return {
        "scenarios": len(results),
        "completed_correctly": sum(r["completed"] and r["duplicates"] == 0 and r["lost"] == 0 for r in results),
        "scenarios_with_duplicates": sum(r["duplicates"] > 0 for r in results),
        "duplicate_effects": sum(r["duplicates"] for r in results),
        "lost_effects": sum(r["lost"] for r in results),
        "raw_calls": sum(r["calls"] for r in results),
    }


def main(out: str = "reports/crash_matrix.json") -> Dict:
    report: Dict = {"workflow": "order saga (reserve -> charge -> durable timer -> ship)", "approaches": {}}
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)
        for name, ck, dd in (("restart", False, False), ("checkpoint", True, False),
                             ("checkpoint+idem", True, True)):
            res = [run_script(base / f"{name}-{i}", sc, ck, dd) for i, sc in enumerate(script_scenarios(ck))]
            report["approaches"][name] = summarise(res)
        per_point: Dict = {}
        for variant in ("shipped", "compensated"):
            scen = engine_scenarios(base, variant)
            for dedupe, name in ((False, "engine"), (True, "engine+idem")):
                res = []
                for i, sc in enumerate(scen):
                    r = run_engine(base / f"{name}-{variant}-{i}", sc, dedupe, variant)
                    assert r["crashed"], sc
                    r["point"] = sc[0]
                    res.append(r)
                key = f"{name} [{variant}]"
                report["approaches"][key] = summarise(res)
                pts: Dict = {}
                for r in res:
                    p = pts.setdefault(r["point"], {"scenarios": 0, "duplicates": 0})
                    p["scenarios"] += 1
                    p["duplicates"] += r["duplicates"]
                per_point[key] = pts
        report["per_crash_point"] = per_point
        fuzz = {}
        seeds = range(200)
        for dedupe, name in ((False, "engine"), (True, "engine+idem")):
            runs = [run_engine_fuzz(base / f"fuzz-{name}-{s}", s, dedupe) for s in seeds]
            fuzz[name] = {
                "runs": len(runs),
                "workflows": sum(r["workflows"] for r in runs),
                "total_crashes": sum(r["restarts"] for r in runs),
                "workflows_correct": sum(r["workflows_correct"] for r in runs),
                "duplicate_effects": sum(r["duplicates"] for r in runs),
                "lost_effects": sum(r["lost"] for r in runs),
            }
        report["random_fuzz"] = {"config": {"seeds": len(seeds), "workflows_per_run": 5, "p_crash_per_point": 0.08,
                                            "max_crashes_per_run": 4}, "results": fuzz}
    Path(out).parent.mkdir(parents=True, exist_ok=True)
    Path(out).write_text(json.dumps(report, indent=2))
    return report


def plot(report: Dict, path: str = "reports/crash_matrix.png") -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    names = list(report["approaches"])
    dup = [report["approaches"][n]["duplicate_effects"] for n in names]
    total = [report["approaches"][n]["scenarios"] for n in names]
    ok = [report["approaches"][n]["completed_correctly"] for n in names]
    fig, ax = plt.subplots(figsize=(9, 3.8))
    ys = range(len(names))
    ax.barh(ys, total, color="#d9d4c7", label="crash scenarios")
    ax.barh(ys, ok, color="#1b7f6b", label="recovered correctly")
    for y, d in zip(ys, dup):
        ax.text(0.3, y, f"{d} duplicate effect(s)", va="center", fontsize=8,
                color="white" if ok[y] > 3 else "#222")
    ax.set_yticks(list(ys), names)
    ax.invert_yaxis()
    ax.set_xlabel("single-crash scenarios (every crash point enumerated)")
    ax.legend(frameon=False, loc="upper center", bbox_to_anchor=(0.5, -0.18), ncol=2)
    ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    fig.savefig(path, dpi=130)


if __name__ == "__main__":
    rep = main()
    plot(rep)
    for name, s in rep["approaches"].items():
        print(f"{name:<28} {s}")
    for name, s in rep["random_fuzz"]["results"].items():
        print(f"fuzz {name:<23} {s}")
