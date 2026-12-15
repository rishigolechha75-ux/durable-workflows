"""Crash-recovery properties, checked at every enumerated crash point."""
import pytest

from bench.crash_matrix import engine_scenarios, run_engine, run_engine_fuzz, run_script, script_scenarios
from dwf import CRASH_POINTS


@pytest.mark.parametrize("variant", ["shipped", "compensated"])
def test_every_crash_point_recovers_exactly_once_with_idempotency(tmp_path, variant):
    scenarios = engine_scenarios(tmp_path, variant)
    assert {p for p, _ in scenarios} == set(CRASH_POINTS)
    for i, sc in enumerate(scenarios):
        r = run_engine(tmp_path / f"s{i}", sc, dedupe=True, variant=variant)
        assert r["crashed"], sc
        assert r["completed"] and r["duplicates"] == 0 and r["lost"] == 0, (sc, r)


def test_without_idempotency_duplicates_only_in_the_execute_window(tmp_path):
    for i, sc in enumerate(engine_scenarios(tmp_path, "shipped")):
        r = run_engine(tmp_path / f"s{i}", sc, dedupe=False, variant="shipped")
        assert r["completed"] and r["lost"] == 0
        assert r["duplicates"] == (1 if sc[0] == "activity.after_execute" else 0), sc


def test_non_sticky_workers_recover_too(tmp_path):
    for i, sc in enumerate(engine_scenarios(tmp_path, "shipped")):
        r = run_engine(tmp_path / f"s{i}", sc, dedupe=True, variant="shipped", sticky=False)
        assert r["completed"] and r["duplicates"] == 0


@pytest.mark.parametrize("seed", range(10))
def test_random_multi_crash_fuzz(tmp_path, seed):
    r = run_engine_fuzz(tmp_path, seed, dedupe=True, n_workflows=3, p=0.15, max_crashes=5)
    assert r["workflows_correct"] == 3 and r["duplicates"] == 0 and r["lost"] == 0


def test_baselines_behave_as_documented(tmp_path):
    restart = [run_script(tmp_path / f"r{i}", sc, False) for i, sc in enumerate(script_scenarios(False))]
    ck = [run_script(tmp_path / f"c{i}", sc, True) for i, sc in enumerate(script_scenarios(True))]
    # restart-from-scratch re-applies every step that ran before the crash
    assert sum(r["duplicates"] for r in restart) == 9
    # checkpointing only leaks in the effect -> checkpoint window
    assert [r["duplicates"] for r in ck] == [0, 1, 0] * 3


def test_checkpoint_script_with_idempotency_keys_is_also_correct(tmp_path):
    """The keys, not the engine, close the effect -> record window."""
    for i, sc in enumerate(script_scenarios(True)):
        r = run_script(tmp_path / f"ci{i}", sc, True, dedupe=True)
        assert r["duplicates"] == 0 and r["lost"] == 0, sc
