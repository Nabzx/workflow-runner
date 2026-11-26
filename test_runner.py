import asyncio

import pytest

from runner import Runner, WorkflowError, validate


def run(nodes):
    """Validate and run a workflow silently; return the Runner to inspect."""
    validate(nodes)
    runner = Runner(nodes, log=lambda line: None)
    asyncio.run(runner.run())
    return runner


def first_time(runner, node, status):
    return next(t for t, n, s in runner.events if n == node and s == status)


def test_sample_runs_in_order_with_parallelism_and_retry():
    nodes = {
        "fetch":  {"deps": [],                  "ms": 300},
        "score":  {"deps": ["fetch"],           "ms": 500, "failTimes": 1},
        "enrich": {"deps": ["fetch"],           "ms": 200},
        "report": {"deps": ["score", "enrich"], "ms": 100},
    }
    r = run(nodes)

    assert r.status == {n: "success" for n in nodes}
    # score failed once, then succeeded on attempt 2
    assert sum(1 for _, n, s in r.events if n == "score" and s == "error") == 1
    # order: nothing starts before its deps succeed
    assert first_time(r, "score", "running") >= first_time(r, "fetch", "success")
    assert first_time(r, "report", "running") >= first_time(r, "score", "success")
    assert first_time(r, "report", "running") >= first_time(r, "enrich", "success")
    # parallelism: enrich finishes while score is still on its first attempt
    assert first_time(r, "enrich", "success") < first_time(r, "score", "error")
    # total ~1400ms (300 + 2 x 500 + 100); run serially it would be ~1600ms+
    assert 1350 <= r.events[-1][0] < 1600


def test_node_failing_three_times_errors_and_skips_everything_downstream():
    nodes = {
        "fetch":  {"deps": [],                  "ms": 10},
        "score":  {"deps": ["fetch"],           "ms": 10, "failTimes": 3},
        "enrich": {"deps": ["fetch"],           "ms": 10},
        "report": {"deps": ["score", "enrich"], "ms": 10},
        "email":  {"deps": ["report"],          "ms": 10},
    }
    r = run(nodes)

    assert r.status == {
        "fetch": "success", "enrich": "success",
        "score": "error", "report": "skipped", "email": "skipped",
    }
    assert sum(1 for _, n, s in r.events if n == "score" and s == "running") == 3
    # skipped nodes never run
    assert not any(n in ("report", "email") and s == "running" for _, n, s in r.events)


def test_cycle_is_rejected_and_named():
    nodes = {
        "fetch": {"deps": [],           "ms": 10},
        "a":     {"deps": ["fetch", "c"], "ms": 10},
        "b":     {"deps": ["a"],        "ms": 10},
        "c":     {"deps": ["b"],        "ms": 10},
    }
    with pytest.raises(WorkflowError, match=r"cycle: a -> b -> c -> a"):
        validate(nodes)


def test_unknown_dependency_is_rejected():
    with pytest.raises(WorkflowError, match="unknown node 'ghost'"):
        validate({"a": {"deps": ["ghost"], "ms": 10}})
