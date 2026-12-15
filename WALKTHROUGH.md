# Walkthrough

A guide to understanding this project well enough to explain and defend it.

## 1. The problem

Take an online order: reserve stock, charge the card, wait an hour, ship. The program can
die between any two lines. After a restart, what should it do?

- Start again from the top: the card is charged twice.
- Save a "last finished step" after each step: better, but the program can die after the
  charge and before the save. The card is still charged twice.
- Then add retries, the one-hour wait, a refund path and a second server, and the simple
  script becomes a fragile state machine spread over queues, cron jobs and status columns.

Durable execution moves that machinery into an engine. You write straight-line code. The
engine makes it behave as though the process never died.

Two facts are worth holding on to from the start:

1. The engine makes the *workflow's state* survive exactly.
2. It cannot make an *external effect* happen exactly once. Effects are at-least-once, and
   idempotency keys turn that into "effectively once".

## 2. Architecture and data flow

There are three kinds of code:

| Kind | Rule | Example |
|---|---|---|
| Workflow | Deterministic, no I/O, yields commands | `order` in `examples/orders.py` |
| Activity | May do anything, may run more than once | `charge_card` |
| Engine | Stores events, leases work, replays | `dwf/` |

One order, as `python -m dwf --db dwf.db history demo` prints it:

```
 1 WorkflowStarted      input
 2 ActivityScheduled    cmd 0  reserve_stock
 3 ActivityCompleted    cmd 0
 4 ActivityScheduled    cmd 1  charge_card
 5 ActivityCompleted    cmd 1
 6 TimerStarted         cmd 2  fire_at
 7 TimerFired           cmd 2
 8 ActivityScheduled    cmd 3  ship
 9 ActivityCompleted    cmd 3
10 WorkflowCompleted    result
```

A *decision* is one pass of workflow code. Suppose a fresh worker picks up this order after
event 5:

1. It claims the workflow, getting a lease and a token.
2. It loads events 1-5 and starts the generator from its first line.
3. The generator yields "run reserve_stock". That is command 0, history has its result, so
   the result is sent straight back in. Nothing is executed.
4. The same happens for command 1, the charge.
5. The generator yields "sleep". Command 2 has no result and is not in history, so the
   replayer emits `TimerStarted` and stops.
6. The store appends event 6 and inserts the timer row in one transaction.

The generator's local variables were rebuilt without being stored anywhere. That is the
whole trick.

## 3. File-by-file tour

Read in this order.

**`dwf/commands.py`**: the vocabulary. Each command has a `signature()`, its kind plus name
and a hash of its arguments. `SimulatedCrash` extends `BaseException` so that a stray
`except Exception` cannot swallow an injected crash.

**`dwf/context.py`**: what workflow authors call. `now()`, `random()` and `uuid()` are side
effects: evaluated once, recorded, and returned unchanged on replay.

**`dwf/replay.py`**: the core.
- `apply()` turns events into lookup tables: what was scheduled, what was resolved, which
  signals are waiting.
- `advance()` drives the generator until it blocks or finishes.
- `_register_leaf()` numbers each command and compares its signature with history.
- `_resolve_leaf()` finds a result, or takes the oldest unused signal of that name.

**`dwf/store.py`**: everything durable. The docstring gives its three rules: atomic
transitions, optimistic concurrency on history, and fencing tokens. Look at
`commit_decision()` (both checks, then all writes) and `claim_activity()` (new, retry-due and
lease-expired tasks in a single query).

**`dwf/worker.py`**: three small loops. `process_decision()` handles the cache and conflicts.
`_run_activity()` separates retryable errors, non-retryable errors, and results that cannot
be stored.

**`dwf/faults.py`**: named crash points. A probe run counts how often each is reached, so the
benchmark can crash at every occurrence and not just a sample.

**`examples/ledger.py`**: the pretend outside world. It is a *separate* database on purpose:
if effects shared the engine's transaction, the hard problem would disappear and the test
would prove nothing.

**`bench/`**: `crash_matrix.py` (simulated crashes and baselines), `sigkill.py` (real
processes), `replay_cost.py` (the cache).

## 4. Design decisions and trade-offs

**Replay code, or store state?** Step Functions stores a position in a declared state
machine. Replay lets you use normal loops, `try/except` and variables, at the price of
requiring deterministic code.

**Generators, or async/await?** With a generator, the engine explicitly receives each
command and controls each resume. `async` reads more naturally but needs a custom event loop
to stay deterministic.

**SQLite, or Postgres?** SQLite gives real transactions with nothing to install, and makes
it cheap to run hundreds of crash scenarios. It costs scale: one writer, one machine.

**Leases, or locks?** A lock held by a dead process blocks forever. A lease expires. But a
slow worker might still be alive when its lease runs out, so leases need fencing tokens.

**Why check both the token and the sequence number?** The token catches a worker that lost
its lease. The sequence number catches a signal or activity result that arrived while the
decision was being computed. Either one alone misses a case.

**Parking, not failing.** If the code has changed, or a value cannot be encoded, the workflow
stays `running` with an error and is retried every 5 seconds. Failing it would turn a
deployment mistake into lost work.

**Sticky cache.** Full replay costs O(n) per decision and O(n²) per workflow. Caching the
suspended generator makes each decision proportional to the new events only. Losing the cache
is always safe.

## 5. How the evaluation works

**Crash matrix.** Run once without a crash and count the hits at each crash point. Then, for
each hit, run again and crash exactly there. That gives 12 scenarios for a normal order and 17
for a compensated one. "Every crash point" means these four instrumented places between
durable steps:

| Crash point | Duplicates without keys (normal order) |
|---|---|
| decision computed, not committed | 0 in 5 scenarios |
| activity claimed, not started | 0 in 3 |
| **activity executed, not recorded** | **3 in 3** |
| timer due, not fired | 0 in 1 |

All the duplicates come from one row. That is the main finding.

**Baselines.** The checkpoint script with idempotency keys also scores 9 out of 9. It was
included on purpose: it shows that the keys give the correctness, and that the engine's value
is the rest (timers, retries, compensation, takeover). Say this before an interviewer does.

**Random crashes.** This covers what single crashes miss: several crashes in one run and
workflows interleaving. Without keys 806 of 1000 workflows were correct; with keys, 1000.

**SIGKILL.** This checks that the simulation is honest. A real kill can land mid-transaction.
42 kills led to 11 extra activity calls and no wrong ledger entries.

**A bug the tests found.** Crashing on every allowed attempt showed that a worker which
recorded a final timeout reported itself idle, although it had just made a workflow runnable.
A long-running worker recovered on its next poll; `run_until_idle` stopped early. The
regression test is the last one in `tests/test_crash.py`.

## 6. Interview questions

1. **What is durable execution?** Running code so that its progress survives process
   failure. Each step's result is logged, and state is rebuilt by re-running the code against
   the log.

2. **Is this exactly-once?** Workflow state transitions are, because they commit in one
   transaction. Activities are at-least-once. With an idempotency key that the external system
   honours, effects are effectively once.

3. **Why can't the engine guarantee exactly-once effects?** Doing the effect and recording it
   are two steps in two systems. A crash between them leaves the engine unable to tell whether
   the effect happened.

4. **Why must workflow code be deterministic?** Results are matched to commands by position.
   If the code takes another branch on replay, result 3 could be given to the wrong call.

5. **How do you get the time or a random number?** Through `ctx.now()` or `ctx.random()`,
   which record the value once and replay it.

6. **What if I change the code of a running workflow?** If a command's signature differs from
   history, the engine parks the workflow. Adding steps after the current point works. Temporal
   also offers explicit version markers, which this project lacks.

7. **What is a fencing token?** An increasing number issued with each lease. Worker A pauses,
   its lease expires, B takes over with a higher token. When A wakes, its write is rejected.

8. **Why both leases and tokens?** The lease lets others take over. The token makes the
   takeover safe.

9. **What happens when a signal arrives during a decision?** It appends an event, so the
   decision's expected sequence number is out of date. The commit raises `ConflictError`, the
   cached generator is thrown away, and the decision is made again.

10. **How do durable timers work?** A timer is a row with a `fire_at` time, not a sleeping
    thread. Any worker can fire it. If all workers are down, it fires late but is not lost.

11. **What is a saga?** A long transaction split into steps, each with an undo action. If
    shipping fails permanently, refund and release. It gives eventual consistency, not
    isolation: others can see the charge before the refund.

12. **Why does throughput not rise with more workers?** SQLite allows one writer, and the
    example activities are almost instant, so every worker queues for the same lock.

13. **How would you scale it?** Shard by workflow id, since workflows share no state. Move to
    Postgres with `SELECT ... FOR UPDATE SKIP LOCKED` for claims. Route a workflow's decisions
    to the worker that has it cached.

14. **When does it still give a wrong result?** When every allowed attempt dies after the
    effect. The workflow compensates for something that did happen, so an order is shipped and
    refunded. A test demonstrates it. The fixes are many more retries and reconciliation with
    the external system.

15. **How do you know your crash tests are not missing points?** Enumeration covers only the
    instrumented points, so I can't claim more than that from it. The SIGKILL test has no such
    list, and it agrees. Neither covers power loss.

## 7. Study further

- Temporal documentation on workflows and determinism: https://docs.temporal.io/workflows
- Garcia-Molina and Salem, "Sagas" (1987): https://dl.acm.org/doi/10.1145/38713.38742
- Martin Kleppmann, "How to do distributed locking" (leases and fencing tokens):
  https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html
- SQLite write-ahead logging: https://sqlite.org/wal.html
- SQLite atomic commit: https://sqlite.org/atomiccommit.html
- Azure Durable Functions, orchestrator code constraints:
  https://learn.microsoft.com/azure/azure-functions/durable/durable-functions-code-constraints
- Stripe on idempotent requests: https://docs.stripe.com/api/idempotent_requests

## 8. Exercises

1. Remove the sequence check in `commit_decision()`. Which test fails, and why?
2. Add activity heartbeats, so that long activities can extend their lease.
3. Add `ctx.version(name)`, so that new code can branch safely for old histories.
