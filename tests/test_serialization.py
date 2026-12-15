"""Values that do not survive a JSON round trip must not crash workers or break replay."""
from dwf import Registry, RetryPolicy


def test_unserialisable_activity_result_fails_once_without_retry(env):
    reg, calls = Registry(), []

    @reg.activity
    def bad(actx):
        calls.append(actx.attempt)
        return {1, 2}  # a set is not JSON

    @reg.workflow
    def wf(ctx, _):
        try:
            yield ctx.activity("bad", retry=RetryPolicy(max_attempts=3))
        except Exception as exc:
            return str(exc)

    wid = env.client.start("wf")
    env.drain(env.worker(registry=reg))
    row = env.client.describe(wid)
    # the side effect already happened, so retrying would only repeat it
    assert calls == [1]
    assert row["status"] == "completed" and "not JSON serialisable" in row["result"]


def test_unserialisable_workflow_output_parks_workflow_and_spares_others(env):
    bad, fixed = Registry(), Registry()

    @bad.workflow(name="wf")
    def wf_bad(ctx, _):
        yield ctx.sleep(1)
        return {1, 2}

    @fixed.workflow(name="wf")
    def wf_fixed(ctx, _):
        yield ctx.sleep(1)
        return [1, 2]

    @bad.workflow
    def healthy(ctx, _):
        yield ctx.sleep(1)
        return "ok"

    wid, other = env.client.start("wf"), env.client.start("healthy")
    w = env.worker(registry=bad)
    w.run_until_idle()
    env.clock.advance(2)
    w.run_until_idle()
    assert env.client.describe(other)["result"] == "ok"
    row = env.client.describe(wid)
    assert row["status"] == "running" and row["error"]["type"] == "TypeError"
    env.clock.advance(10)
    env.worker(registry=fixed).run_until_idle()
    assert env.client.describe(wid)["result"] == [1, 2]


def test_side_effect_value_is_identical_live_and_on_replay(env):
    reg, seen = Registry(), []

    @reg.workflow
    def wf(ctx, _):
        value = yield ctx.side_effect("pair", lambda: (1, {2: "x"}))
        seen.append(value)
        yield ctx.sleep(1)
        return value

    env.client.start("wf")
    env.worker(registry=reg).run_until_idle()
    env.clock.advance(2)
    env.worker(registry=reg).run_until_idle()  # fresh worker: full replay
    assert len(seen) == 2 and seen[0] == seen[1] == [1, {"2": "x"}]
