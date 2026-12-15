# durable-workflows

A small workflow engine in Python and SQLite that survives being killed halfway through.

Say an order has to reserve stock, charge a card, wait an hour and then ship. If the server
dies after the charge, you don't want to start over and charge the card again. Here you write
those steps as a normal Python generator, and the engine logs each one as it finishes. When a
worker dies, another one replays the log to get back to the same line and carries on.

Temporal and Azure Durable Functions work on the same idea. This version is about 1,300 lines,
because I wanted to see how the core of it works without the rest of a production system in
the way.

```python
@registry.workflow
def order(ctx, req):
    yield ctx.activity("reserve_stock", req["order_id"], req["qty"])
    yield ctx.activity("charge_card", req["order_id"], req["amount"])
    yield ctx.sleep(3600)                      # still fires if every worker restarts
    try:
        yield ctx.activity("ship", req["order_id"], req["address"])
    except ActivityFailure:                    # couldn't ship, so undo the rest
        yield ctx.gather(ctx.activity("refund", req["order_id"], req["amount"]),
                         ctx.activity("release_stock", req["order_id"], req["qty"]))
```

## Trying it

Needs Python 3.11 or 3.12.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt

python -m dwf --db dwf.db start order '{"order_id": "o1", "qty": 1, "amount": 10}' --id demo
python -m dwf --db dwf.db worker --app examples.orders --seconds 2
python -m dwf --db dwf.db history demo
```

`history` prints the event log, which is the easiest way to see what the engine is doing. To
watch it recover, start a worker without `--seconds`, `kill -9` it in the middle of an order
and start another.

Workflows can also wait for a signal from outside:

```bash
python -m dwf --db dwf.db start approval '{"order_id": "o2", "amount": 25}' --id appr
python -m dwf --db dwf.db signal appr approve '{"ok": true}'
python -m dwf --db dwf.db worker --app examples.orders --seconds 2
python -m dwf --db dwf.db status appr
```

There's an HTTP API with a worker built in (`python -m dwf --db dwf.db serve --app
examples.orders`), or use Docker:

```bash
docker build -t durable-workflows . && docker run -p 8000:8000 durable-workflows
curl -X POST localhost:8000/workflows -H 'content-type: application/json' \
  -d '{"type": "chain", "input": 3, "id": "c1"}'
curl localhost:8000/workflows/c1
```

## Does it actually recover?

Most of the work here went into testing that. There are four places in the worker where a crash
could land between two saved steps. The crash test runs an order once to count how often each is
reached, then runs it again for every one of those moments, crashing right there and restarting
with a fresh worker. Afterwards it checks a separate ledger database, standing in for the
payment and shipping systems, for anything missing or done twice.

| | Crashes tried | Came out right | Effects done twice |
|---|---|---|---|
| Plain script, rerun from the top | 6 | 1 | 9 |
| Script that saves its progress | 9 | 6 | 3 |
| Same script, with idempotency keys | 9 | 9 | 0 |
| Engine, order ships | 12 | 9 | 3 |
| Engine with keys, order ships | 12 | 12 | 0 |
| Engine, shipping fails and gets refunded | 17 | 13 | 4 |
| Engine with keys, shipping fails | 17 | 17 | 0 |

Nothing was ever lost, but without idempotency keys things do get done twice. It always happens
in the same gap: the card has been charged, and the worker dies before writing that down. The
engine can't fix this alone, since the payment system isn't part of its transaction. What it can
do is hand each step a key that stays the same across retries, so the other side can ignore the
repeat.

Row three matters too. A simple script with saved progress and keys gets the same score, so the
keys are what stop the double charge. The engine is worth having for the things that script
doesn't do: retries, long waits, signals, parallel steps, refunds, and another worker
picking up where a dead one left off.

Two more tests go beyond a single crash:

- 1,000 orders with crashes at random moments (716 in total). All 1,000 came out right with
  keys, and 806 without.
- 2,000 orders on four real worker processes, with one killed by SIGKILL every 0.1 s. After 42
  kills all 2,000 were correct. The kills led to 11 repeated calls, which the ledger ignored.

## Speed

On an Apple M5 it gets through roughly 370 to 660 orders a second, depending on the run. One
worker, two or four made no real difference (635, 664 and 651 in the saved run). SQLite only
lets one process write at a time, and these example steps finish instantly, so the workers
spend their time queueing for the database.

Replaying the log on every step gets slow as it grows. Workers therefore keep paused workflows
in memory and only read new events. For a 1,000-step workflow that takes a step from 2.53 ms to
0.10 ms. Throwing that cache away is always safe.

![replay cost](reports/replay_cost.png)

Raw numbers are in `reports/`. To rerun them:

```bash
python -m pytest              # 56 tests
python -m bench.crash_matrix
python -m bench.replay_cost
python -m bench.sigkill
```

## What it doesn't do

- It runs on one machine, because of SQLite.
- If a worker dies right after shipping on every allowed attempt, the workflow decides shipping
  failed and refunds an order that did go out. There's a test showing this at the bottom of
  `tests/test_crash.py`. More retries make it rarer, but only checking with the shipping system
  would fix it.
- I tested killed processes, not power cuts or a corrupted disk.
- A step that runs past its timeout gets retried even if the first copy is still going. There
  are no heartbeats.
- If you change the code of a workflow that's already running, it gets parked with an error
  until the code matches its history again. There's no versioning.
- The HTTP API has no login.
- Anything passed between steps has to be JSON.

## Where things are

`dwf/replay.py` is the interesting file and `dwf/store.py` is the one that has to be right. The
order example is in `examples/orders.py`, and the crash tests are in `bench/` and `tests/`.
[WALKTHROUGH.md](WALKTHROUGH.md) goes through the design in more detail.

MIT licensed.
