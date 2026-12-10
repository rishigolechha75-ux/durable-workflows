"""Integration tests: store + worker + example application."""
import pytest

from dwf import Client, NonRetryableError, Registry, RetryPolicy, Store, Worker
from tests.conftest import ORDER


def test_order_happy_path(env):
    wf = env.client.start("order", ORDER)
    env.drain()
    row = env.client.describe(wf)
    assert row["status"] == "completed"
    assert row["result"]["status"] == "shipped"
    assert [k for k, _, _ in env.ledger.effects(wf)] == ["reserve", "charge", "ship"]


def test_order_compensation_on_permanent_failure(env):
    wf = env.client.start("order", {**ORDER, "address": "nowhere"})
    env.drain()
    row = env.client.describe(wf)
    assert row["result"]["status"] == "compensated"
    kinds = sorted(k for k, _, _ in env.ledger.effects(wf))
    assert kinds == ["charge", "refund", "release", "reserve"]
    # compensations net the money out
    assert sum(a for k, _, a in env.ledger.effects(wf) if k in ("charge", "refund")) == 0


def test_timer_does_not_fire_early(env):
    wf = env.client.start("order", {**ORDER, "delay": 60})
    w = env.worker()
    w.run_until_idle()
    env.clock.advance(59)
    w.run_until_idle()
    assert env.client.describe(wf)["status"] == "running"
    env.clock.advance(2)
    w.run_until_idle()
    w.run_until_idle()
    assert env.client.describe(wf)["status"] == "completed"


def test_start_is_idempotent(env):
    a = env.client.start("order", ORDER, workflow_id="fixed")
    b = env.client.start("order", {**ORDER, "amount": 1}, workflow_id="fixed")
    assert a == b == "fixed"
    assert sum(1 for e in env.client.history("fixed") if e["kind"] == "WorkflowStarted") == 1


def test_signal_buffered_before_wait_and_rejected_after_completion(env):
    wf = env.client.start("approval", {"order_id": "o9", "amount": 3})
    env.client.signal(wf, "approve", {"ok": True})  # arrives before the workflow runs
    env.drain()
    assert env.client.describe(wf)["result"] == {"status": "charged"}
    with pytest.raises(ValueError):
        env.client.signal(wf, "approve", {"ok": True})
    with pytest.raises(KeyError):
        env.client.signal("missing", "approve", None)


def test_rejection_path(env):
    wf = env.client.start("approval", {"order_id": "o9", "amount": 3})
    env.drain()
    assert env.client.describe(wf)["status"] == "running"
    env.client.signal(wf, "approve", {"ok": False})
    env.drain()
    assert env.client.describe(wf)["result"] == {"status": "rejected"}
    assert env.ledger.effects(wf) == []


def flaky_registry(fail_times, policy, non_retryable=False):
    reg = Registry()
    calls = []

    @reg.activity
    def flaky(actx):
        calls.append(actx.attempt)
        if len(calls) <= fail_times:
            if non_retryable:
                raise NonRetryableError("no")
            raise RuntimeError(f"transient {len(calls)}")
        return "ok"

    @reg.workflow
    def wf(ctx, _):
        try:
            return (yield ctx.activity("flaky", retry=policy))
        except Exception as exc:
            return f"failed: {type(exc).__name__}"

    return reg, calls


def test_retry_with_exponential_backoff(env):
    reg, calls = flaky_registry(2, RetryPolicy(max_attempts=5, initial=10, coefficient=2, maximum=100))
    wf = env.client.start("wf")
    w = env.worker(registry=reg)
    w.run_until_idle()
    assert calls == [1]
    env.clock.advance(9.9)
    w.run_until_idle()
    assert calls == [1]  # backoff of 10s not yet elapsed
    env.clock.advance(0.2)
    w.run_until_idle()
    assert calls == [1, 2]
    env.clock.advance(19.9)  # second delay is 20s
    w.run_until_idle()
    assert calls == [1, 2]
    env.clock.advance(0.2)
    w.run_until_idle()
    w.run_until_idle()
    assert calls == [1, 2, 3]
    assert env.client.describe(wf)["result"] == "ok"


def test_retries_exhausted_raise_into_workflow(env):
    reg, calls = flaky_registry(99, RetryPolicy(max_attempts=3, initial=1))
    wf = env.client.start("wf")
    env.drain(env.worker(registry=reg))
    assert calls == [1, 2, 3]
    assert env.client.describe(wf)["result"] == "failed: ActivityFailure"


def test_non_retryable_error_fails_immediately(env):
    reg, calls = flaky_registry(99, RetryPolicy(max_attempts=5), non_retryable=True)
    wf = env.client.start("wf")
    env.drain(env.worker(registry=reg))
    assert calls == [1]
    assert env.client.describe(wf)["result"] == "failed: ActivityFailure"


def test_lease_expiry_reassigns_activity_and_fences_stale_worker(env):
    wf = env.client.start("order", ORDER)
    a, b = env.worker(worker_id="A"), env.worker(worker_id="B")
    a.process_decision()
    claim_a = a.store.claim_activity("A", env.clock.now())  # A takes reserve_stock and "hangs"
    assert claim_a is not None and claim_a.attempt == 1
    assert b.store.claim_activity("B", env.clock.now()) is None  # still leased
    env.clock.advance(claim_a.timeout + 1)
    claim_b = b.store.claim_activity("B", env.clock.now())
    assert claim_b.attempt == 2
    assert b.store.complete_activity(claim_b, "res-o1", env.clock.now())
    # A wakes up and tries to report: rejected by the attempt fencing token
    assert not a.store.complete_activity(claim_a, "late", env.clock.now())
    env.drain(b)
    assert env.client.describe(wf)["result"]["reservation"] == "res-o1"


def test_final_attempt_timeout_fails_activity(env):
    reg = Registry()

    @reg.workflow
    def wf(ctx, _):
        try:
            yield ctx.activity("slow", retry=RetryPolicy(max_attempts=1), timeout=5)
        except Exception as exc:
            return type(exc).__name__

    wid = env.client.start("wf")
    w = env.worker(registry=reg)
    w.process_decision()
    assert w.store.claim_activity("x", env.clock.now()) is not None  # never completes
    env.clock.advance(6)
    assert w.store.claim_activity("y", env.clock.now()) is None
    w.run_until_idle()
    assert env.client.describe(wid)["result"] == "ActivityFailure"


def test_decision_lease_fencing(env):
    wf = env.client.start("order", ORDER)
    claim1 = env.store.claim_decision(env.clock.now(), lease=5)
    env.clock.advance(6)
    claim2 = env.store.claim_decision(env.clock.now(), lease=5)
    assert claim2.token == claim1.token + 1
    from dwf import ConflictError
    with pytest.raises(ConflictError):
        env.store.commit_decision(claim1, 1, [], env.clock.now())
    env.store.commit_decision(claim2, 1, [("ActivityScheduled", {
        "cmd": 0, "sig": {}, "name": "reserve_stock", "args": ["o1", 2],
        "retry": RetryPolicy().to_dict(), "timeout": 30.0})], env.clock.now())
    assert env.client.history(wf)[-1]["kind"] == "ActivityScheduled"


def test_history_conflict_forces_redecide(env):
    wf = env.client.start("approval", {"order_id": "o", "amount": 1})
    claim = env.store.claim_decision(env.clock.now(), lease=5)
    env.client.signal(wf, "approve", {"ok": True})  # history moves under the decider
    from dwf import ConflictError
    with pytest.raises(ConflictError):
        env.store.commit_decision(claim, 1, [], env.clock.now())


def test_sticky_and_non_sticky_produce_identical_histories(tmp_path):
    from tests.conftest import Env
    hist = {}
    for sticky in (True, False):
        (tmp_path / str(sticky)).mkdir()
        e = Env(tmp_path / str(sticky))
        wid = e.client.start("order", {**ORDER, "address": "nowhere"}, workflow_id="w")
        w = e.drain(e.worker(sticky=sticky))
        hist[sticky] = [(x["kind"], x["data"]) for x in e.client.history(wid)]
        if sticky:
            assert w.stats["cache_hit"] > 0
        else:
            assert w.stats["cache_hit"] == 0
    assert hist[True] == hist[False]


def test_cache_eviction_is_safe(env):
    ids = [env.client.start("chain", 5) for _ in range(6)]
    w = env.worker(cache_size=2)
    # interleave: all pending decisions, then all activities, so 6 workflows compete for 2 slots
    for _ in range(20):
        while w.process_decision():
            pass
        while w.process_activity():
            pass
    assert all(env.client.describe(i)["result"] == 5 for i in ids)
    assert w.stats["cache_miss"] > 6  # evictions forced full replays


def test_nondeterministic_code_is_parked_then_resumed_by_fixed_code(env):
    v1, v2 = Registry(), Registry()

    @v1.activity
    def step(actx, n):
        return n

    v2.activities.update(v1.activities)

    @v1.workflow(name="wf")
    def wf_v1(ctx, _):
        a = yield ctx.activity("step", 1)
        yield ctx.sleep(10)
        return a

    @v2.workflow(name="wf")
    def wf_bad(ctx, _):
        a = yield ctx.activity("step", 2)  # different args at the same position
        return a

    wid = env.client.start("wf")
    env.worker(registry=v1).run_until_idle()
    bad = env.worker(registry=v2)
    env.clock.advance(10)
    bad.run_until_idle()
    assert bad.stats["nondeterminism"] == 1
    row = env.client.describe(wid)
    assert row["status"] == "running" and row["error"]["type"] == "NonDeterminismError"
    env.clock.advance(10)
    env.drain(env.worker(registry=v1))
    assert env.client.describe(wid)["result"] == 1


def test_unknown_workflow_type_is_parked(env):
    wid = env.client.start("does_not_exist")
    w = env.worker()
    w.run_until_idle()
    assert w.stats["unknown_workflow"] == 1
    assert env.client.describe(wid)["status"] == "running"


def test_concurrent_threads_complete_everything(env):
    import threading
    ids = [env.client.start("order", {**ORDER, "order_id": f"o{i}", "delay": 0}) for i in range(30)]
    from dwf import SystemClock
    stop = threading.Event()
    workers = [Worker(Store(env.db), env.registry, clock=SystemClock()) for _ in range(4)]
    threads = [threading.Thread(target=w.run_forever, args=(stop, 0.001)) for w in workers]
    for t in threads:
        t.start()
    client = Client(Store(env.db))
    try:
        for i in ids:
            assert client.wait(i, timeout=60)["status"] == "completed"
    finally:
        stop.set()
        for t in threads:
            t.join()
    assert len(env.ledger.effects()) == 30 * 3
