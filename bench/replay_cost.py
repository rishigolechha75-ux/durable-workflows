"""Replay cost vs history length: sticky cache vs full replay.

Runs the `chain(n)` workflow (n sequential activities, so 2n+2 events) with a
single in-process worker and measures time spent in decisions and number of
events loaded from the store.

Without the sticky cache every decision reloads and replays the whole history,
so total work grows as O(n^2). With it, each decision only loads the 1-2 new
events, O(n) total.

Run:  python -m bench.replay_cost   (writes reports/replay_cost.json and .png)
"""
from __future__ import annotations

import json
import tempfile
import time
from pathlib import Path

from dwf import Client, FakeClock, Store, Worker
from examples.orders import registry

SIZES = [10, 50, 100, 250, 500, 1000]


def measure(n: int, sticky: bool) -> dict:
    with tempfile.TemporaryDirectory() as tmp:
        clock = FakeClock()
        store = Store(str(Path(tmp) / "e.db"), synchronous="NORMAL")
        wf = Client(store, clock).start("chain", n)
        w = Worker(Store(store.path), registry, clock=clock, sticky=sticky)
        decision_time = 0.0
        t0 = time.perf_counter()
        while True:
            d0 = time.perf_counter()
            did_d = w.process_decision()
            decision_time += time.perf_counter() - d0
            did_a = w.process_activity()
            if not (did_d or did_a):
                break
        total = time.perf_counter() - t0
        row = store.get_workflow(wf)
        assert row["status"] == "completed" and row["result"] == n
        return {
            "n_activities": n, "sticky": sticky, "decisions": w.stats["decisions"],
            "events_loaded": w.stats["events_loaded"],
            "decision_time_s": round(decision_time, 4),
            "mean_decision_ms": round(1000 * decision_time / w.stats["decisions"], 4),
            "total_time_s": round(total, 4),
        }


def main(out: str = "reports/replay_cost.json") -> list:
    rows = []
    for n in SIZES:
        for sticky in (True, False):
            # best of 3 to reduce noise
            best = min((measure(n, sticky) for _ in range(3)), key=lambda r: r["decision_time_s"])
            print(json.dumps(best))
            rows.append(best)
    Path(out).parent.mkdir(parents=True, exist_ok=True)
    Path(out).write_text(json.dumps({"note": "best of 3 runs, SQLite synchronous=NORMAL, Apple M5",
                                     "results": rows}, indent=2))
    plot(rows, out.replace(".json", ".png"))
    return rows


def plot(rows: list, path: str) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, axes = plt.subplots(1, 2, figsize=(10, 4))
    colors = {True: "#1b7f6b", False: "#c4572a"}
    for sticky in (True, False):
        rs = [r for r in rows if r["sticky"] == sticky]
        label = "sticky cache" if sticky else "full replay"
        xs = [r["n_activities"] for r in rs]
        axes[0].plot(xs, [r["mean_decision_ms"] for r in rs], "o-", color=colors[sticky], label=label)
        axes[1].plot(xs, [r["events_loaded"] for r in rs], "o-", color=colors[sticky], label=label)
    axes[0].set(xlabel="activities in workflow", ylabel="mean decision latency (ms)",
                title="Decision latency vs history length")
    axes[1].set(xlabel="activities in workflow", ylabel="events loaded (total)", yscale="log",
                title="Events read from store")
    for ax in axes:
        ax.grid(alpha=0.3)
        ax.legend(frameon=False)
        ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    fig.savefig(path, dpi=130)


if __name__ == "__main__":
    main()
