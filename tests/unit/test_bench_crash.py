"""The crash benchmark's trace, counts and prediction (no Spark, no services)."""

from __future__ import annotations

import os
import subprocess
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("pyspark")

from bench import crash
from bench.crash_job import RUN_ENV, Kill, Spec, Tracer, kill_marked, marked_processes, read_trace
from tributary.config import Settings
from tributary.events import event_id, event_time
from tributary.stream import reconcile
from tributary.stream.sink import SinkResult
from tributary.warehouse import stream_health


def at(ms: int) -> str:
    return datetime.fromtimestamp(1_798_000_000 + ms / 1000, UTC).isoformat()


def event(name: str, batch: int, attempt: int = 1, ms: int = 0, **extra: Any) -> dict[str, Any]:
    return {"t": at(ms), "attempt": attempt, "event": name, "batch": batch, **extra}


def committed(batch: int, partition: int, rows: int, inserted: int, attempt: int) -> dict[str, Any]:
    return event(
        "partition_committed", batch, attempt, partition=partition, rows=rows, inserted=inserted
    )


def killed_after_one_partition() -> list[dict[str, Any]]:
    """Batch 1 dies with partition 0 in the table; the restart replays it, then runs batch 2."""
    return [
        event("batch_started", 0),
        committed(0, 0, 10, 10, 1),
        event("spark_committed", 0),
        event("counters_recorded", 0),
        event("batch_started", 1),
        committed(1, 0, 7, 7, 1),
        event("kill", 1),
        event("batch_started", 1, 2),
        committed(1, 0, 7, 0, 2),
        committed(1, 1, 5, 5, 2),
        event("spark_committed", 1, 2),
        event("batch_started", 2, 2),
        committed(2, 0, 3, 3, 2),
        event("spark_committed", 2, 2),
        event("counters_recorded", 2, 2),
    ]


def test_a_replays_absorbed_rows_are_counted_from_the_trace() -> None:
    counts = crash.replay_counts(killed_after_one_partition())
    assert counts == {"replayed": [1], "absorbed": 7, "absorbed_by_batch": {"1": 7}}


def test_a_committed_batch_with_no_report_has_no_counters() -> None:
    assert crash.without_counters(killed_after_one_partition()) == [1]


def test_the_counter_window_runs_from_the_commit_file_to_the_report() -> None:
    events = [
        event("spark_committed", 0, ms=100),
        event("offsets_logged", 1, ms=150),
        event("counters_recorded", 0, ms=300),
        event("spark_committed", 1, ms=1_000),
        event("counters_recorded", 1, ms=1_100),
    ]
    windows = crash.counter_windows(events)
    assert windows["ms"] == {"0": 200.0, "1": 100.0}
    assert (windows["median_ms"], windows["max_ms"]) == (150.0, 200.0)
    assert (windows["batches_with_a_next_one"], windows["next_offsets_logged_first"]) == (1, 1)


def test_the_prediction_follows_from_the_controls_partition_sizes() -> None:
    sizes = [(2, 30), (0, 10), (1, 20)]  # as they finished, not in partition order
    control = {
        "result": {"expected": 500},
        "events": [committed(crash.BATCH, p, n, n, 1) for p, n in sizes],
    }
    doc = crash.predict(control)
    assert doc["partition_rows"] == {"0": 10, "1": 20, "2": 30}
    assert {name: p["absorbed"] for name, p in doc["points"].items()} == {
        "offsets-logged": 0,
        "partition-1": 10,
        "partition-2": 30,
        "partitions-committed": 60,
        "progress-recorded": 60,
        "spark-committed": 0,
    }
    assert [n for n, p in doc["points"].items() if not p["replayed"]] == ["spark-committed"]


def test_the_late_event_is_the_only_difference_between_the_two_topics() -> None:
    plain, late = crash.crash_events(), crash.crash_events(late=True)
    [extra] = [e for e in late if event_id(e) == crash.LATE_ID]
    assert [e for e in late if e is not extra] == plain
    position = late.index(extra)
    assert crash.BATCH * crash.CAP < position < (crash.BATCH + 1) * crash.CAP
    newest = max(event_time(e) for e in late[:position])
    assert (newest - event_time(extra)).total_seconds() == crash.LATE_BEHIND_S


def test_offsets_are_read_from_sparks_log_file(tmp_path: Path) -> None:
    text = 'v1\n{"batchWatermarkMs":0}\n{"bench.crash.sample":{"2":8310,"1":8417,"0":8265}}'
    assert crash.end_offsets(text) == {"0": 8265, "1": 8417, "2": 8310}


def test_a_spec_survives_the_command_line() -> None:
    spec = Spec("/tmp/t.jsonl", 1, Kill("partition_committed", 4, 2))
    assert Spec.loads(spec.dumps()) == spec
    assert Spec.loads(Spec("x", 2).dumps()).kill is None


def test_the_tracer_kills_at_the_nth_commit_of_its_batch_and_nowhere_else(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    killed: list[int] = []
    monkeypatch.setattr(Tracer, "_die", lambda _self, _step, batch: killed.append(batch))
    trace = tmp_path / "trace.jsonl"
    tracer = Tracer(Spec(str(trace), 1, Kill("partition_committed", 4, 2)), "dbname=x", "run")
    result = SinkResult(5, 5, 0.0)
    for batch in (3, 4):
        tracer("batch_started", batch)
        tracer("partition_committed", batch, result)
        assert killed == []
        if batch == 3:
            tracer("partition_committed", batch, result)
    tracer("partition_committed", 4, result)
    assert killed == [4]
    assert [r["event"] for r in read_trace(trace)].count("partition_committed") == 4


@pytest.mark.skipif(not Path("/proc/self/environ").exists(), reason="needs /proc")
def test_a_kill_reaches_a_child_in_another_process_group() -> None:
    """PySpark's worker daemon leaves the driver's group; a killpg would leave it running."""
    run = uuid.uuid4().hex
    code = (
        "import subprocess, sys, time;"
        " subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'],"
        " start_new_session=True);"
        " print('up', flush=True); time.sleep(60)"
    )
    parent = subprocess.Popen(
        [sys.executable, "-c", code], env={**os.environ, RUN_ENV: run}, stdout=subprocess.PIPE
    )
    assert parent.stdout is not None
    parent.stdout.readline()
    deadline = time.monotonic() + 10
    while len(marked_processes(run)) < 2 and time.monotonic() < deadline:
        time.sleep(0.01)
    assert len(marked_processes(run)) == 2
    kill_marked(run)
    assert parent.wait(timeout=10) == -9
    while marked_processes(run) and time.monotonic() < deadline:
        time.sleep(0.01)
    assert marked_processes(run) == []


def test_the_before_arm_does_not_change_a_check_on_another_thread(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``late-before`` and ``late-after`` run side by side; only the first may ignore gaps."""
    real = stream_health.recording_gaps
    patched, other_checked = threading.Event(), threading.Event()

    def check_stream(*_args: object, **_kwargs: object) -> bool:
        reads_gaps = stream_health.recording_gaps is real
        if reads_gaps:
            other_checked.set()
        else:
            patched.set()
            other_checked.wait(0.5)  # leave the patch in place for the other arm to run into
        return reads_gaps

    monkeypatch.setattr(stream_health, "check_stream", check_stream)
    monkeypatch.setattr(stream_health, "summary", lambda check: [check])
    monkeypatch.setattr(reconcile, "plan_pass", lambda *_args: None)
    monkeypatch.setattr(crash, "absent_ids", lambda *_args: [])

    def judge(name: str) -> bool:
        checked: bool = crash.judge_late(Settings(), crash.BY_NAME[name], {}, [])["check"]
        return checked

    with ThreadPoolExecutor(2) as pool:
        before = pool.submit(judge, "late-before")
        assert patched.wait(10)
        after = pool.submit(judge, "late-after")
        assert (before.result(10), after.result(10)) == (False, True)


def test_every_committed_run_matches_the_prediction_made_before_it() -> None:
    predicted = crash.read("prediction")
    for name, want in predicted["points"].items():
        doc = crash.read(name)
        got = {**doc["result"], "commits_after_kill": doc["after_kill"]["commits"]}
        got["replayed"] = doc["result"]["replayed"] == [crash.BATCH]
        assert {k: got[k] for k in want} == want, name
    for name, want in predicted["late"].items():
        doc = crash.read(name)
        check = doc["check"]
        got = {**check, "check": check["check"]["status"], "missing": doc["result"]["missing"]}
        assert {k: got[k] for k in want} == want, name


@pytest.mark.parametrize("name", [p.name for p in crash.POINTS])
def test_a_committed_runs_totals_follow_from_its_trace(name: str) -> None:
    """The showcase replays the traces, so each must add up to the totals beside it."""
    doc = crash.read(name)
    events, result = doc["events"], doc["result"]
    inserted = sum(int(e["inserted"]) for e in events if e["event"] == "partition_committed")
    assert inserted == result["landed"] == result["expected"] - result["missing"]
    assert crash.replay_counts(events).items() <= result.items()
    assert crash.without_counters(events) == result["batches_without_counters"]
    assert [e["t"] for e in events] == sorted(e["t"] for e in events)
    assert len([e for e in events if e["event"] == "kill"]) == (doc["after_kill"] is not None)
