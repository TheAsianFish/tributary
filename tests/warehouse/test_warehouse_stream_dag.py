"""``raw_recentchange`` under ``dag.test()`` when the stream has dropped rows.

A batch committed just now with dropped rows and Kafka offsets, or a gap where a
batch's counters should be, is put in ``ops.stream_progress``. The pass itself (a
Spark batch over Kafka) is replaced by a stand-in that records what a pass over
those offsets would record, or fails; everything else (the coverage query, the task
chain, the check and its row in ``ops.quality_runs``) runs for real against
PostgreSQL.

Named to run after ``test_warehouse_refresh.py``: these runs emit the raw asset's
event too, and that module's first run expects to be the one that sees new rows.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psycopg
import pytest

from tributary.stream.reconcile import PassPlan, PassResult, record_pass
from tributary.stream.sink import BatchHealth, ensure_schema, record_health

from .test_warehouse_refresh import run, task_states

pytestmark = pytest.mark.warehouse

TOPIC = f"test.dag.{uuid.uuid4().hex[:8]}"
BATCH_ID = 900_000_000 + uuid.uuid4().int % 1_000_000


def planted(batch_id: int, start: int | None, end: int, dropped: int) -> BatchHealth:
    return BatchHealth(
        query="warehouse",
        batch_id=batch_id,
        input_rows=end - (start or 0),
        dropped_by_watermark=dropped,
        malformed_rows=0,
        future_rows=0,
        canary_rows=0,
        watermark=datetime.now(UTC),
        start_offsets=None if start is None else {TOPIC: {"0": start}},
        end_offsets={TOPIC: {"0": end}},
        query_id=TOPIC,
    )


@pytest.fixture(params=["dropped", "gap"])
def unsettled(request: pytest.FixtureRequest, conninfo: str) -> Iterator[str]:
    """Offsets 1,000 to 1,500 need a pass: their batch dropped 35 rows, or it was committed
    and its counters never written, which only the batches around it can show."""
    ensure_schema(conninfo, "ops.sql")
    with psycopg.connect(conninfo) as conn:
        row = conn.execute("SELECT clock_timestamp()").fetchone()
    assert row is not None
    planted_at = row[0]
    record_health(conninfo, planted(BATCH_ID, None, 1_000, 0))
    if request.param == "dropped":
        record_health(conninfo, planted(BATCH_ID + 1, 1_000, 1_500, 35))
    record_health(conninfo, planted(BATCH_ID + 2, 1_500, 1_600, 0))
    yield str(request.param)
    with psycopg.connect(conninfo, autocommit=True) as conn:
        conn.execute(
            "DELETE FROM ops.stream_progress WHERE query = 'warehouse' AND query_id = %s",
            (TOPIC,),
        )
        conn.execute("DELETE FROM ops.reconcile_runs WHERE topic = %s", (TOPIC,))
        # The verdicts on the planted batch go with it. Left behind, the red one would be
        # the warehouse's newest stream_loss row, and the next run of this directory on
        # the same database would read it into every answer's provenance.
        conn.execute(
            "DELETE FROM ops.quality_runs WHERE check_type = 'stream_loss' AND recorded_at >= %s",
            (planted_at,),
        )


class FakeSpark:
    def stop(self) -> None:
        pass


@pytest.fixture
def passes(monkeypatch: pytest.MonkeyPatch, conninfo: str) -> list[dict[str, Any]]:
    """Every call the task makes to ``run_pass``; the stand-in records a covering pass."""
    from tributary.stream import reconcile

    calls: list[dict[str, Any]] = []

    def fake_pass(_spark: object, settings: Any, run_id: str, **kwargs: Any) -> PassResult:
        calls.append({"run_id": run_id, **kwargs})
        result = PassResult(
            topic=TOPIC,
            start_offsets={TOPIC: {"0": 1_000}},
            end_offsets={TOPIC: {"0": 1_500}},
            records=500,
            landed=500,  # every dropped row was a copy of a landed event
            malformed=0,
            future=0,
            canary=0,
            missing_records=0,
            missing=(),
            recovered=0,
            left_missing=frozenset(),
            dry_run=False,
            seconds=0.1,
            started_at=datetime.now(UTC),
        )
        return replace(result, pass_id=record_pass(settings.pg_conninfo, run_id, result))

    monkeypatch.setattr(reconcile, "build_session", lambda _settings: FakeSpark())
    monkeypatch.setattr(reconcile, "plan_pass", fake_plan)
    monkeypatch.setattr(reconcile, "run_pass", fake_pass)
    return calls


def fake_plan(*_args: object) -> PassPlan:
    """The window a real plan would make here, without asking the broker."""
    return PassPlan({"0": 1_500}, {"0": 1_000}, batches=1)


def stream_check(conninfo: str, run_id: str) -> tuple[str, dict[str, Any]]:
    with psycopg.connect(conninfo) as conn:
        row = conn.execute(
            "SELECT status, details FROM ops.quality_runs"
            " WHERE run_id = %s AND check_name = 'stream_loss_warehouse'",
            (run_id,),
        ).fetchone()
    assert row is not None
    return str(row[0]), dict(row[1])


def test_what_is_unsettled_gets_a_pass_and_the_check_then_passes(
    airflow_db: Path, conninfo: str, unsettled: str, passes: list[dict[str, Any]]
) -> None:
    dagrun = run("raw_recentchange", f"raw_recentchange (uncovered: {unsettled})")
    states = task_states(dagrun)
    assert (states["reconcile_drops"], states["check_stream"]) == ("success", "success")
    assert [(c["run_id"], c["start"]) for c in passes] == [(dagrun.run_id, "uncovered")]
    status, details = stream_check(conninfo, dagrun.run_id)
    assert status == "pass"
    covered = "covered_dropped" if unsettled == "dropped" else "covered_recording_gaps"
    assert details[covered] >= (35 if unsettled == "dropped" else 1)

    # Covered now: the next run has nothing to reconcile and starts no Spark.
    again = run("raw_recentchange", f"raw_recentchange (covered: {unsettled})")
    assert task_states(again)["reconcile_drops"] == "skipped"
    assert len(passes) == 1


def test_a_failed_pass_still_records_the_check_red(
    airflow_db: Path, conninfo: str, unsettled: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tributary.stream import reconcile

    def broken(*_args: object, **_kwargs: object) -> None:
        raise RuntimeError("broker unreachable")

    monkeypatch.setattr(reconcile, "build_session", lambda _settings: FakeSpark())
    monkeypatch.setattr(reconcile, "plan_pass", fake_plan)
    monkeypatch.setattr(reconcile, "run_pass", broken)
    dagrun = run("raw_recentchange", f"raw_recentchange (pass fails: {unsettled})")
    states = task_states(dagrun)
    assert (states["reconcile_drops"], states["check_stream"]) == ("failed", "failed")
    status, details = stream_check(conninfo, dagrun.run_id)
    assert status == "fail"
    uncovered = "uncovered_dropped" if unsettled == "dropped" else "recording_gaps"
    assert details[uncovered] >= (35 if unsettled == "dropped" else 1)
