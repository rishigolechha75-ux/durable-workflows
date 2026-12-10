"""Unit tests for the replayer in isolation (no database)."""
import pytest

from dwf import ActivityFailure, NonDeterminismError, Replayer
from dwf.commands import ActivityCmd


def ev(seq, kind, **data):
    return {"seq": seq, "kind": kind, "data": data}


def started(inp=None):
    return ev(1, "WorkflowStarted", type="t", input=inp)


def make(fn, events):
    r = Replayer(fn, "wf", "t", lambda: 100.0)
    r.apply(events)
    return r


def two_steps(ctx, x):
    a = yield ctx.activity("a", x)
    b = yield ctx.activity("b", a)
    return a + b


def test_first_decision_schedules_first_activity_only():
    out = make(two_steps, [started(1)]).advance()
    assert [k for k, _ in out] == ["ActivityScheduled"]
    assert out[0][1]["cmd"] == 0 and out[0][1]["name"] == "a" and out[0][1]["args"] == [1]


def test_replay_feeds_recorded_results_and_completes():
    sig_a = ActivityCmd("a", [1]).signature()
    sig_b = ActivityCmd("b", [10]).signature()
    hist = [
        started(1),
        ev(2, "ActivityScheduled", cmd=0, sig=sig_a),
        ev(3, "ActivityCompleted", cmd=0, result=10),
        ev(4, "ActivityScheduled", cmd=1, sig=sig_b),
        ev(5, "ActivityCompleted", cmd=1, result=5),
    ]
    out = make(two_steps, hist).advance()
    assert out == [("WorkflowCompleted", {"result": 15})]


def test_incremental_apply_matches_full_replay():
    sig_a = ActivityCmd("a", [1]).signature()
    r = make(two_steps, [started(1)])
    r.advance()
    r.apply([ev(2, "ActivityScheduled", cmd=0, sig=sig_a), ev(3, "ActivityCompleted", cmd=0, result=10)])
    out = r.advance()
    assert [k for k, _ in out] == ["ActivityScheduled"] and out[0][1]["args"] == [10]


def test_changed_code_raises_nondeterminism():
    hist = [started(1), ev(2, "ActivityScheduled", cmd=0, sig=ActivityCmd("other", [1]).signature())]
    with pytest.raises(NonDeterminismError):
        make(two_steps, hist).advance()


def test_changed_arguments_raise_nondeterminism():
    hist = [started(1), ev(2, "ActivityScheduled", cmd=0, sig=ActivityCmd("a", [2]).signature())]
    with pytest.raises(NonDeterminismError):
        make(two_steps, hist).advance()


def test_side_effect_runs_once_and_replays_recorded_value():
    calls = []

    def wf(ctx, _):
        v = yield ctx.side_effect("pick", lambda: calls.append(1) or 42)
        yield ctx.sleep(1)
        return v

    out = make(wf, [started()]).advance()
    assert [k for k, _ in out] == ["SideEffectRecorded", "TimerStarted"]
    assert calls == [1]
    rec, timer = out[0][1], out[1][1]
    assert timer["fire_at"] == 101.0
    hist = [started(), ev(2, "SideEffectRecorded", **rec), ev(3, "TimerStarted", **timer), ev(4, "TimerFired", cmd=1)]
    out = make(wf, hist).advance()
    assert out == [("WorkflowCompleted", {"result": 42})]
    assert calls == [1]  # not re-executed on replay


def test_activity_failure_is_raised_into_workflow():
    def wf(ctx, _):
        try:
            yield ctx.activity("a")
        except ActivityFailure as exc:
            return f"caught {exc.attempts}"

    sig = ActivityCmd("a", []).signature()
    hist = [started(), ev(2, "ActivityScheduled", cmd=0, sig=sig),
            ev(3, "ActivityFailed", cmd=0, name="a", error={"type": "X", "message": "boom"}, attempts=3)]
    assert make(wf, hist).advance() == [("WorkflowCompleted", {"result": "caught 3"})]


def test_uncaught_workflow_exception_fails_workflow():
    def wf(ctx, _):
        yield ctx.sleep(0)
        raise ValueError("bad input")

    hist = [started(), ev(2, "TimerStarted", cmd=0, sig={"kind": "timer", "seconds": 0.0}, fire_at=100),
            ev(3, "TimerFired", cmd=0)]
    out = make(wf, hist).advance()
    assert out[0][0] == "WorkflowFailed" and out[0][1]["error"]["type"] == "ValueError"


def test_gather_schedules_all_children_then_waits_for_all():
    def wf(ctx, _):
        return (yield ctx.gather(ctx.activity("a"), ctx.activity("b")))

    out = make(wf, [started()]).advance()
    assert [d["cmd"] for _, d in out] == [0, 1]
    sa, sb = out[0][1]["sig"], out[1][1]["sig"]
    partial = [started(), ev(2, "ActivityScheduled", cmd=0, sig=sa), ev(3, "ActivityScheduled", cmd=1, sig=sb),
               ev(4, "ActivityCompleted", cmd=1, result="B")]
    assert make(wf, partial).advance() == []
    full = partial + [ev(5, "ActivityCompleted", cmd=0, result="A")]
    assert make(wf, full).advance() == [("WorkflowCompleted", {"result": ["A", "B"]})]


def test_signal_consumed_in_arrival_order_and_only_once():
    def wf(ctx, _):
        a = yield ctx.wait_signal("s")
        b = yield ctx.wait_signal("s")
        return [a, b]

    hist = [started(), ev(2, "SignalReceived", name="s", payload=1), ev(3, "SignalReceived", name="s", payload=2)]
    out = make(wf, hist).advance()
    kinds = [k for k, _ in out]
    assert kinds == ["SignalWaitStarted", "SignalConsumed", "SignalWaitStarted", "SignalConsumed", "WorkflowCompleted"]
    assert out[-1][1]["result"] == [1, 2]


def test_signal_for_other_name_does_not_unblock():
    def wf(ctx, _):
        return (yield ctx.wait_signal("go"))

    out = make(wf, [started(), ev(2, "SignalReceived", name="stop", payload=None)]).advance()
    assert [k for k, _ in out] == ["SignalWaitStarted"]


def test_plain_function_workflow_completes_immediately():
    assert make(lambda ctx, x: x * 2, [started(21)]).advance() == [("WorkflowCompleted", {"result": 42})]


def test_yielding_non_command_is_an_error():
    def wf(ctx, _):
        yield 5

    out = make(wf, [started()])
    with pytest.raises(TypeError):
        out.advance()


def test_nested_gather_rejected():
    def wf(ctx, _):
        yield ctx.gather(ctx.gather(ctx.sleep(1)))

    out = make(wf, [started()]).advance()  # raised inside the workflow -> workflow fails
    assert out[0][0] == "WorkflowFailed" and out[0][1]["error"]["type"] == "TypeError"
