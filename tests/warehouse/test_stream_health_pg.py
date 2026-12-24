"""The stream's loss counters and the stream_loss check against PostgreSQL.

Rows are written under a query name unique to the test, with ``committed_at``
moved into 2001 so the window read here holds nothing else, and deleted after.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from importlib.resources import files
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import psycopg
import pytest
from psycopg.types.json import Jsonb

from tributary.stream import job
from tributary.stream.sink import RECORD_PROGRESS, BatchHealth, ensure_schema, record_health
from tributary.warehouse.stream_health import (
    RecordingGap,
    Thresholds,
    evaluate,
    uncovered_spans,
    window_counts,
)

if TYPE_CHECKING:
    from pyspark.sql.streaming.listener import QueryProgressEvent

pytestmark = pytest.mark.warehouse

DAY = datetime(2001, 1, 1, tzinfo=UTC)


@pytest.fixture
def query(conninfo: str) -> Iterator[str]:
    ensure_schema(conninfo, "ops.sql")
    name = f"test-{uuid.uuid4().hex[:8]}"
    yield name
    with psycopg.connect(conninfo, autocommit=True) as conn:
        conn.execute("DELETE FROM ops.stream_progress WHERE query = %s", (name,))


def health(query: str, batch_id: int, **counts: Any) -> BatchHealth:
    values: dict[str, Any] = {
        "input_rows": 100,
        "dropped_by_watermark": 0,
        "malformed_rows": 0,
        "future_rows": 0,
        "canary_rows": 0,
    }
    values.update(counts)
    return BatchHealth(query=query, batch_id=batch_id, watermark=DAY, **values)


def move_into_2001(conninfo: str, query: str) -> None:
    with psycopg.connect(conninfo, autocommit=True) as conn:
        conn.execute(
            "UPDATE ops.stream_progress SET committed_at = %s + batch_id * interval '1 minute'"
            " WHERE query = %s",
            (DAY, query),
        )


def test_the_counters_join_the_sinks_row_for_the_same_batch(conninfo: str, query: str) -> None:
    newest = DAY + timedelta(minutes=5)
    with psycopg.connect(conninfo, autocommit=True) as conn:
        conn.execute(RECORD_PROGRESS, (query, 7, newest, 98, 98))
    record_health(conninfo, health(query, 7, dropped_by_watermark=2))
    # A batch whose every row was dropped has no sink row: the counters stand alone.
    record_health(conninfo, health(query, 8, dropped_by_watermark=100))
    # A replayed progress report replaces, never adds.
    record_health(conninfo, health(query, 8, dropped_by_watermark=100))
    with psycopg.connect(conninfo) as conn:
        rows = conn.execute(
            "SELECT batch_id, max_event_ts, rows, inserted, input_rows, dropped_by_watermark,"
            " watermark FROM ops.stream_progress WHERE query = %s ORDER BY batch_id",
            (query,),
        ).fetchall()
    assert rows == [
        (7, newest, 98, 98, 100, 2, DAY),
        (8, None, 0, 0, 100, 100, DAY),
    ]


def test_a_batchs_kafka_offsets_join_its_row(conninfo: str, query: str) -> None:
    topic = {"wiki.recentchange": {"0": 100, "1": 7}}
    record_health(
        conninfo,
        health(
            query, 3, start_offsets=topic, end_offsets={"wiki.recentchange": {"0": 150, "1": 9}}
        ),
    )
    record_health(conninfo, health(query, 4))  # a source that is not Kafka: no offsets
    with psycopg.connect(conninfo) as conn:
        rows = conn.execute(
            "SELECT batch_id, start_offsets, end_offsets FROM ops.stream_progress"
            " WHERE query = %s ORDER BY batch_id",
            (query,),
        ).fetchall()
    assert rows == [
        (3, topic, {"wiki.recentchange": {"0": 150, "1": 9}}),
        (4, None, None),
    ]


def test_the_window_sums_each_querys_batches(conninfo: str, query: str) -> None:
    record_health(conninfo, health(query, 1))
    record_health(conninfo, health(query, 2, future_rows=1))
    record_health(conninfo, health(query, 3, dropped_by_watermark=40, malformed_rows=2))
    move_into_2001(conninfo, query)

    [mine] = [c for c in window_counts(conninfo, DAY, DAY + timedelta(hours=1)) if c.query == query]
    assert (mine.batches, mine.input_rows, mine.dropped_by_watermark) == (3, 300, 40)
    assert (mine.malformed_rows, mine.future_rows, mine.rejected_rows) == (2, 1, 3)
    # Batch 3 committed at 00:03: a window ending at 00:02 leaves it out.
    [early] = [
        c for c in window_counts(conninfo, DAY, DAY + timedelta(minutes=2)) if c.query == query
    ]
    assert (early.batches, early.dropped_by_watermark) == (2, 0)

    check = evaluate(mine, Thresholds(), window=timedelta(hours=1), now=DAY)
    assert check.status == "fail"
    assert check.failures == 43


def test_the_schema_script_stays_idempotent(conninfo: str) -> None:
    ensure_schema(conninfo, "ops.sql")
    ensure_schema(conninfo, "ops.sql")
    with psycopg.connect(conninfo) as conn:
        nullable = conn.execute(
            "SELECT is_nullable FROM information_schema.columns"
            " WHERE table_schema = 'ops' AND table_name = 'stream_progress'"
            " AND column_name = 'max_event_ts'"
        ).fetchone()
    assert nullable == ("YES",)


def test_rerunning_the_schema_script_does_not_wait_behind_a_reader(conninfo: str) -> None:
    """Every recorded check re-runs ops.sql. On a migrated table it must take no lock
    that waits behind an open reader: a waiting ALTER queues every later stream write
    behind it, so the sink would stall for as long as the reader's transaction lasts."""
    ensure_schema(conninfo, "ops.sql")
    with psycopg.connect(conninfo) as reader:
        reader.execute("SELECT count(*) FROM ops.stream_progress")  # holds ACCESS SHARE
        with psycopg.connect(conninfo) as conn:
            conn.execute("SET lock_timeout = '1s'")
            conn.execute(files("tributary").joinpath("sql", "ops.sql").read_bytes())
        reader.rollback()


TOPIC = "wiki.recentchange"
HOUR = timedelta(hours=1)


def span(query: str, batch_id: int, start: int | None, end: int, **more: Any) -> BatchHealth:
    """A recorded batch that read ``[start, end)`` of partition 0 (None: a query's first)."""
    return health(
        query,
        batch_id,
        start_offsets=None if start is None else {TOPIC: {"0": start}},
        end_offsets={TOPIC: {"0": end}},
        **{"query_id": "q1", **more},
    )


def gaps(conninfo: str, query: str, start: datetime = DAY) -> list[tuple[int | None, int, int]]:
    """(after batch, before batch, records) of each uncovered gap in the hour from ``start``."""
    return [
        (g.after_batch, g.before_batch, g.records)
        for g in uncovered_spans(conninfo, start, start + HOUR, query)
        if isinstance(g, RecordingGap)
    ]


def progress(query: str, batch_id: int, start: int, end: int, dropped: int) -> QueryProgressEvent:
    """The listener's event, with the fields the job reads from it."""
    report = SimpleNamespace(
        name=query,
        id="q1",
        batchId=batch_id,
        numInputRows=end - start,
        inputRowsPerSecond=0.0,
        processedRowsPerSecond=0.0,
        durationMs={},
        eventTime={},
        observedMetrics={},
        stateOperators=[
            SimpleNamespace(
                operatorName="dedupe",
                numRowsTotal=0,
                numRowsDroppedByWatermark=dropped,
                numRowsRemoved=0,
            )
        ],
        sources=[
            SimpleNamespace(
                startOffset=f'{{"{TOPIC}":{{"0":{start}}}}}',
                endOffset=f'{{"{TOPIC}":{{"0":{end}}}}}',
                latestOffset=None,
            )
        ],
    )
    return cast("QueryProgressEvent", SimpleNamespace(progress=report))


def test_a_batch_whose_counter_write_failed_turns_the_check_red(
    conninfo: str, query: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Batch 2 dropped its only row as late and its counters were lost: no sink row, no
    counters, no replay. All that is left of it is that batch 3 starts past batch 1's end."""

    def fails_once(conn: str, batch: BatchHealth) -> None:
        if batch.batch_id == 2:
            raise psycopg.OperationalError("server closed the connection unexpectedly")
        record_health(conn, batch)

    monkeypatch.setattr(job, "record_health", fails_once)
    listener = job.ProgressLogger(conninfo)
    listener.onQueryProgress(progress(query, 0, 0, 100, 0))
    listener.onQueryProgress(progress(query, 1, 100, 200, 0))
    listener.onQueryProgress(progress(query, 2, 200, 201, 1))
    listener.onQueryProgress(progress(query, 3, 201, 300, 0))
    move_into_2001(conninfo, query)

    [mine] = [c for c in window_counts(conninfo, DAY, DAY + HOUR) if c.query == query]
    check = evaluate(mine, Thresholds(), window=HOUR, now=DAY)
    assert check.status == "fail"
    assert check.details["recording_gaps"] == 1
    assert check.details["recording_gap_records"] == 1
    # The number dropped is unknown, so it is not reported as a count of dropped rows.
    assert check.details["dropped_by_watermark"] == 0
    assert gaps(conninfo, query) == [(1, 3, 1)]


def test_an_unbroken_chain_has_no_gap(conninfo: str, query: str) -> None:
    record_health(conninfo, span(query, 0, None, 100))  # Spark reports no start for batch 0
    record_health(conninfo, span(query, 1, 100, 200))
    record_health(conninfo, span(query, 3, 200, 300))  # batch 2 read nothing: not recorded
    move_into_2001(conninfo, query)
    assert gaps(conninfo, query) == []


def test_the_windows_edge_is_not_a_gap_but_one_across_it_is(conninfo: str, query: str) -> None:
    """Batches 4 and 5 are committed at 00:04 and 00:05; the window opens between them."""
    record_health(conninfo, span(query, 3, 200, 300))
    record_health(conninfo, span(query, 4, 300, 400))
    record_health(conninfo, span(query, 5, 400, 500))
    move_into_2001(conninfo, query)
    opens = DAY + timedelta(minutes=4, seconds=30)
    assert gaps(conninfo, query, opens) == []
    record_health(conninfo, span(query, 5, 450, 500))
    move_into_2001(conninfo, query)
    assert gaps(conninfo, query, opens) == [(4, 5, 50)]


def test_a_missing_first_batch_is_a_gap_from_offset_0(conninfo: str, query: str) -> None:
    record_health(conninfo, span(query, 1, 100, 200))
    move_into_2001(conninfo, query)
    assert gaps(conninfo, query) == [(None, 1, 100)]


def test_only_the_current_querys_batches_are_compared(conninfo: str, query: str) -> None:
    """A reset checkpoint starts a new query at offset 0, whose batches overwrite the old
    one's from batch 0 up: what is left of the old query must not be read as its chain."""
    record_health(conninfo, span(query, 1, 500, 600, query_id="old"))
    record_health(conninfo, span(query, 2, 700, 800, query_id="old"))
    record_health(conninfo, span(query, 0, None, 50, query_id="new"))
    record_health(conninfo, span(query, 1, 50, 90, query_id="new"))
    move_into_2001(conninfo, query)
    assert gaps(conninfo, query) == []


def test_a_pass_over_a_gap_covers_it(conninfo: str, query: str) -> None:
    record_health(conninfo, span(query, 0, None, 100))
    record_health(conninfo, span(query, 2, 180, 300))
    move_into_2001(conninfo, query)

    def a_pass(start: int) -> None:
        with psycopg.connect(conninfo, autocommit=True) as conn:
            conn.execute(
                "INSERT INTO ops.reconcile_runs (run_id, query, topic, start_offsets, end_offsets,"
                " records, landed, malformed, future, canary, missing, recovered, left_missing,"
                " dry_run, seconds, started_at) VALUES ('test', %s, %s, %s, %s, 0, 0, 0, 0, 0, 0,"
                " 0, 0, false, 1, now())",
                (query, TOPIC, Jsonb({TOPIC: {"0": start}}), Jsonb({TOPIC: {"0": 300}})),
            )

    try:
        a_pass(150)  # starts inside the gap
        assert gaps(conninfo, query) == [(0, 2, 80)]
        a_pass(100)
        assert gaps(conninfo, query) == []
        [mine] = [c for c in window_counts(conninfo, DAY, DAY + HOUR) if c.query == query]
        assert (mine.gaps, mine.covered_gaps) == (0, 1)
        assert evaluate(mine, Thresholds(), window=HOUR, now=DAY).status == "pass"
    finally:
        with psycopg.connect(conninfo, autocommit=True) as conn:
            conn.execute("DELETE FROM ops.reconcile_runs WHERE query = %s", (query,))
