# durable-workflows

A small durable execution engine, written from scratch in Python on SQLite. You write a
multi-step process as an ordinary generator function. The engine records every step in an
event log, so if the process is killed at any point, another worker rebuilds the function's
state by replaying the log and carries on from where it stopped.

This is the idea behind systems such as Temporal, AWS Step Functions and Azure Durable
Functions, reduced to about 1,300 lines so the mechanism can be read in one sitting. The
focus is on testing it: crashes are injected at every instrumented point between two durable
steps, worker processes are killed with SIGKILL under load, and an external ledger is
audited for lost or repeated effects.

```python
@registry.workflow
def order(ctx, req):
    yield ctx.activity("reserve_stock", req["order_id"], req["qty"])
    yield ctx.activity("charge_card", req["order_id"], req["amount"])
    yield ctx.sleep(3600)                      # durable timer: survives restarts
    try:
        yield ctx.activity("ship", req["order_id"], req["address"])
    except ActivityFailure:                    # saga: undo what was done
        yield ctx.gather(ctx.activity("refund", req["order_id"], req["amount"]),
                         ctx.activity("release_stock", req["order_id"], req["qty"]))
```

## Results

### One crash at every crash point

Each scenario runs an order (reserve, charge, wait, ship) with one crash injected at one
exact point, then restarts with an empty worker. "Correct" means the order finished and the
ledger holds each effect exactly once. Source: `reports/crash_matrix.json`.

| Approach | Crash scenarios | Correct | Duplicate effects | Lost effects |
|---|---|---|---|---|
| Script, restarted from the top | 6 | 1 | 9 | 0 |
| Script with a checkpoint after each step | 9 | 6 | 3 | 0 |
| Script with checkpoints and idempotency keys | 9 | 9 | 0 | 0 |
| Engine, order ships | 12 | 9 | 3 | 0 |
| Engine with idempotency keys, order ships | 12 | 12 | 0 | 0 |
| Engine, shipping fails and is compensated | 17 | 13 | 4 | 0 |
| Engine with idempotency keys, compensated | 17 | 17 | 0 | 0 |

![crash matrix](reports/crash_matrix.png)

- **The engine alone does not give exactly-once effects.** Every duplicate comes from one
  window: the effect has happened but its result is not recorded yet. No engine can close
  that window by itself, because the external system is outside its transaction.
- **Idempotency keys close the window, not the engine.** A linear script with checkpoints
  and keys is just as correct here. What the engine adds is everything that script lacks:
  retries with backoff, durable timers, signals, parallel steps, compensation, takeover by
  another worker, and a stable key supplied for each step.

### Random crashes

200 seeded runs of 5 concurrent orders, up to 4 crashes per run, 716 crashes in total.

| Approach | Workflows correct | Duplicate effects | Lost effects |
|---|---|---|---|
| Engine | 806 / 1000 | 196 | 0 |
| Engine with idempotency keys | 1000 / 1000 | 0 | 0 |

### Real processes and SIGKILL

2,000 orders with a 50 ms durable timer each, idempotency keys on. Apple M5, Python 3.11,
SQLite WAL with `synchronous=FULL`. Source: `reports/sigkill.json`.

| Worker processes | SIGKILLs | Workflows correct | Duplicates | Lost | Activity calls | Workflows/s |
|---|---|---|---|---|---|---|
| 1 | 0 | 2000 / 2000 | 0 | 0 | 6000 | 634.95 |
| 2 | 0 | 2000 / 2000 | 0 | 0 | 6000 | 664.34 |
| 4 | 0 | 2000 / 2000 | 0 | 0 | 6000 | 650.51 |
| 4, one killed every 0.1 s | 42 | 2000 / 2000 | 0 | 0 | 6011 | 470.03 |

- The kills caused 11 repeated activity calls. The ledger absorbed all of them.
- **Adding workers does not add throughput.** SQLite allows one writer at a time and these
  activities do almost no work, so the write lock is the bottleneck. More workers would help
  when activities spend their time waiting on slow external calls.
- Each row is a single run. Throughput on this laptop varied a lot between runs (the
  single-worker case ranged from about 370 to 635 workflows/s), so read these as an order of
  magnitude. The correctness columns were the same every time.

### Cost of replay

A workflow of n sequential activities. Without a cache, every decision replays the whole
history. The "sticky" cache keeps the suspended generator in memory and loads only new
events. Best of 3 runs, `synchronous=NORMAL`. Source: `reports/replay_cost.json`.

| Activities | Events loaded, cached | Events loaded, full replay | Mean decision, cached | Mean decision, full replay |
|---|---|---|---|---|
| 10 | 11 | 121 | 0.1381 ms | 0.1644 ms |
| 100 | 101 | 10,201 | 0.1157 ms | 0.3491 ms |
| 1000 | 1,001 | 1,002,001 | 0.0991 ms | 2.5266 ms |

![replay cost](reports/replay_cost.png)

The cache is only an optimisation. A test checks that cached and uncached workers write
identical histories.

## Architecture

```mermaid
flowchart LR
    C[Client / CLI / HTTP API] -->|start, signal| S[(SQLite store<br/>events, workflows,<br/>activity tasks, timers)]
    subgraph W[Worker, any number of processes]
        D[Decision loop] --> R[Replayer<br/>re-runs workflow code]
        A[Activity loop] --> F[Activity functions]
        T[Timer loop]
    end
    S -->|lease + fencing token| D
    R -->|new events, one transaction| S
    S -->|lease + attempt number| A
    F -->|result or error| S
    T -->|fire due timers| S
    F -->|idempotency key| X[External systems]
```

## How it works

1. **Workflows yield commands.** `ctx.activity(...)`, `ctx.sleep(...)`, `ctx.wait_signal(...)`
   and `ctx.gather(...)` return descriptions of work. They perform no I/O.
2. **A decision replays history.** The worker re-runs the generator, answering each command
   with its recorded result. At the first command without a result it stops and appends the
   new events and tasks in one transaction.
3. **Activities run at least once.** A worker leases a task. If it dies, the lease expires
   and another worker retries. `actx.idempotency_key` is the same for every attempt.
4. **Stale workers are fenced off.** Each claim carries an increasing token. A paused worker
   that wakes up after its lease expired cannot commit.
5. **Changed code is detected.** Each command's signature is stored. If replay yields a
   different command, the workflow is parked with a `NonDeterminismError` and can resume
   once the code is fixed.

## Setup

Python 3.11 or 3.12. The engine itself uses only the standard library; FastAPI is for the
HTTP API.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
```

## Run

```bash
# start workflows, send a signal, then let a worker run them for 2 seconds
python -m dwf --db dwf.db start order '{"order_id": "o1", "qty": 1, "amount": 10}' --id demo
python -m dwf --db dwf.db start approval '{"order_id": "o2", "amount": 25}' --id appr
python -m dwf --db dwf.db signal appr approve '{"ok": true}'
python -m dwf --db dwf.db worker --app examples.orders --seconds 2
python -m dwf --db dwf.db history demo
python -m dwf --db dwf.db status appr

# HTTP API with an embedded worker
python -m dwf --db dwf.db serve --app examples.orders --port 8000
curl -X POST localhost:8000/workflows -H 'content-type: application/json' \
  -d '{"type": "chain", "input": 3, "id": "c1"}'
curl localhost:8000/workflows/c1

# Docker
docker build -t durable-workflows . && docker run -p 8000:8000 durable-workflows
```

To see recovery by hand, run a worker without `--seconds`, `kill -9` it part-way through an
order, and start another one.

## Tests and benchmarks

```bash
python -m pytest              # 56 tests
python -m bench.crash_matrix  # every crash point, plus random crashes
python -m bench.replay_cost
python -m bench.sigkill       # real processes
```

CI runs the tests and the crash matrix on Python 3.11 and 3.12, then builds the Docker image
and completes a workflow inside the container.

## Project structure

```
dwf/
  commands.py   commands a workflow can yield, retry policy, errors
  context.py    the ctx object passed to workflows
  replay.py     deterministic replayer
  store.py      SQLite event log, leases, fencing, timers
  worker.py     decision, activity and timer loops; sticky cache
  faults.py     crash injection
  client.py  registry.py  clock.py  cli.py  api.py
examples/       order saga, approval flow, external ledger
bench/          crash matrix, replay cost, SIGKILL test
reports/        JSON results and charts
tests/
```

`WALKTHROUGH.md` explains the design in depth.

## Limitations

- **One machine.** SQLite gives one writer and one host. A distributed version would need a
  server database or sharding by workflow id.
- **"Timed out" does not mean "did not happen".** If a worker dies after the effect on every
  allowed attempt, the workflow sees a failure and compensates, although the effect took
  place. `tests/test_crash.py` demonstrates this: an order is shipped and then refunded.
  Real systems handle it with many retries and reconciliation.
- **Process crashes only.** SIGKILL is tested; power loss and disk corruption are not.
- **No heartbeats.** An activity that outlives its timeout is retried while the first copy
  may still be running.
- **No versioning or history truncation.** Changing a running workflow's code parks it, and
  histories grow without limit.
- **No authentication** on the HTTP API, and no child workflows, cancellation or nested
  `gather`.
- Values passed between steps must be JSON-serialisable.

## License

MIT
