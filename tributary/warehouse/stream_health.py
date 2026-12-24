"""The ``stream_loss`` check: what the stream job dropped or rejected on the way in.

Two kinds of loss never reach either sink, so no count over the tables can see
them: rows the dedup operator drops because they are behind the watermark, and
records the parser rejects (malformed, or an event time further ahead of its
Kafka record time than the skew bound). The stream job writes both per batch
into ``ops.stream_progress`` from its progress reports, with the batch's Kafka
offsets; this module sums the batches of the last
``TRIBUTARY_STREAM_CHECK_WINDOW_HOURS`` per query and records one check per
query in ``ops.quality_runs``.

A row the watermark dropped is not necessarily a lost event: Spark counts a late
row before the dedup can know that it is a copy of an event that already landed
(a redelivery, a producer retry, a replay), so a counter alone cannot tell a
duplicate from a loss. A reconciliation pass (:mod:`tributary.stream.reconcile`)
reads the topic itself and settles it: each event below the committed offsets is
in ``raw.recentchange``, rejected, or missing, and the missing ones are written
back. So, for the warehouse query:

- ``fail`` when more dropped rows than ``TRIBUTARY_STREAM_MAX_DROPPED_ROWS``
  (default 0) sit in batches no pass has covered (a pass covers a batch when it
  read every offset the batch read), or when an event a pass in the window found
  missing is still not in ``raw.recentchange``, or when the rejected records
  exceed ``TRIBUTARY_STREAM_MAX_REJECTED_FRACTION`` of the input (default 0.1%:
  one bad record among thousands is the producer's problem, a steady share is
  the pipeline's);
- ``fail`` too when a stretch of the topic that no pass has covered was read by
  batches with no counters on record, a **recording gap** (next paragraph);
- ``pass`` otherwise, with the counts in ``details``;
- no check at all for a query with no batch in the window.

The counters are the last of a batch's writes: the progress listener records them
after Spark has committed the batch. If the job dies in between, or that one write
fails, the batch is never replayed and its counters never exist, and a sum over the
recorded batches cannot tell "dropped nothing" from "nobody knows". The offsets can:
each recorded batch must start where the one before it ended. A stretch between two
recorded batches of the current streaming query is a :class:`RecordingGap`. How many
rows it dropped is unknown, so gaps are counted on their own, never as dropped rows,
and a pass settles them the same way. A gap shows once a later batch is recorded:
a job that dies there and reads nothing more leaves nothing to compare with.

With no pass on record this is otherwise the check before reconciliation existed:
every dropped row counts. The lake query's drops are never covered (a pass judges
PostgreSQL, and nothing writes back to Iceberg), so its check still fails on the
counter (or on a recording gap, until it leaves the window); the per-hour
PostgreSQL-against-Iceberg reconciliation names what the lake lacks.

The warehouse query's check targets ``raw.recentchange``, which every mart is
built from, so an answer's provenance names it when it fails; the lake query's
targets ``lake.raw.recentchange``, as the reconciliation's checks do.
"""

from __future__ import annotations

import sys
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Protocol

import psycopg
import structlog
from psycopg.rows import TupleRow

from tributary.config import Settings
from tributary.stream.sink import Offsets, ensure_schema
from tributary.warehouse.quality import CheckResult, CheckStatus, record_checks

log = structlog.get_logger(__name__)

SOURCE = "stream"
CHECK_TYPE = "stream_loss"
TARGETS = {"warehouse": "raw.recentchange", "lake": "lake.raw.recentchange"}

WINDOW_SQL = (
    "SELECT query, count(*), coalesce(sum(input_rows), 0), coalesce(sum(dropped_by_watermark), 0),"
    " coalesce(sum(malformed_rows), 0), coalesce(sum(future_rows), 0),"
    " coalesce(sum(canary_rows), 0), min(committed_at), max(committed_at)"
    " FROM ops.stream_progress"
    " WHERE input_rows IS NOT NULL AND committed_at >= %s AND committed_at <= %s"
    " GROUP BY query ORDER BY query"
)


DROPPED_SQL = (
    "SELECT query, batch_id, dropped_by_watermark, start_offsets, end_offsets, committed_at,"
    " reported_at FROM ops.stream_progress"
    " WHERE input_rows IS NOT NULL AND dropped_by_watermark > 0"
    " AND committed_at >= %s AND committed_at <= %s"
    " ORDER BY query, batch_id"
)
PASSES_SQL = (
    "SELECT id, query, start_offsets, end_offsets, finished_at FROM ops.reconcile_runs"
    " WHERE finished_at >= %s AND NOT dry_run ORDER BY id"
)
# A dry run judges but repairs nothing, so it covers nothing either: if it did, the
# DAG would see no uncovered batch and never run the pass that writes the events back.
# Events a pass in the window found missing and that are still not in the table,
# whatever any later pass did (an id written since, by anyone, no longer counts).
STILL_MISSING_SQL = (
    "SELECT r.query, count(DISTINCT m.event_id) FROM ops.reconcile_missing m"
    " JOIN ops.reconcile_runs r ON r.id = m.pass_id"
    " WHERE r.finished_at >= %s AND r.finished_at <= %s"
    " AND NOT EXISTS (SELECT 1 FROM raw.recentchange c WHERE c.event_id = m.event_id)"
    " GROUP BY r.query"
)
# The window's recorded batches of each query's current streaming query (its newest
# report's query_id: a reset checkpoint starts a new one, whose offsets restart), with
# where the batch before each ended. Only the rows that do not start there come back,
# and the window's first, whose predecessor is older than the window.
CHAIN_SQL = (
    "WITH recorded AS (SELECT query, batch_id, query_id, start_offsets, end_offsets, reported_at"
    " FROM ops.stream_progress WHERE input_rows IS NOT NULL AND end_offsets IS NOT NULL"
    " AND committed_at >= %s AND committed_at <= %s),"
    " current AS (SELECT DISTINCT ON (query) query, query_id FROM recorded"
    " ORDER BY query, reported_at DESC NULLS LAST, batch_id DESC),"
    " chain AS (SELECT r.*, lag(r.batch_id) OVER w AS previous_id,"
    " lag(r.end_offsets) OVER w AS previous_end FROM recorded r JOIN current c"
    " ON c.query = r.query AND c.query_id IS NOT DISTINCT FROM r.query_id"
    " WINDOW w AS (PARTITION BY r.query ORDER BY r.batch_id))"
    " SELECT query, batch_id, query_id, start_offsets, reported_at, previous_id, previous_end"
    " FROM chain WHERE previous_id IS NULL OR start_offsets IS DISTINCT FROM previous_end"
    " ORDER BY query, batch_id"
)
BEFORE_SQL = (
    "SELECT batch_id, end_offsets FROM ops.stream_progress"
    " WHERE query = %s AND batch_id < %s AND query_id IS NOT DISTINCT FROM %s"
    " AND input_rows IS NOT NULL AND end_offsets IS NOT NULL ORDER BY batch_id DESC LIMIT 1"
)


class OffsetSpan(Protocol):
    """A stretch of the topic a query read, and when that was recorded."""

    @property
    def query(self) -> str: ...
    @property
    def start_offsets(self) -> Offsets | None: ...
    @property
    def end_offsets(self) -> Offsets | None: ...
    @property
    def reported_at(self) -> datetime | None: ...


@dataclass(frozen=True, slots=True)
class DroppedBatch:
    """A batch that dropped rows as late, and where it read in the topic."""

    query: str
    batch_id: int
    dropped: int
    start_offsets: Offsets | None
    end_offsets: Offsets | None
    committed_at: datetime | None = None
    reported_at: datetime | None = None
    """When its progress report (and so its offsets) was recorded, by the database clock."""


@dataclass(frozen=True, slots=True)
class PassWindow:
    """The offsets one reconciliation pass read: ``[start, end)`` per partition."""

    pass_id: int
    query: str
    start_offsets: Offsets
    end_offsets: Offsets
    finished_at: datetime | None = None
    """When the pass was recorded, by the database clock."""


@dataclass(frozen=True, slots=True)
class RecordingGap:
    """Offsets the query read in batches whose loss counters were never recorded."""

    query: str
    before_batch: int
    """The recorded batch the gap was seen from: it does not start where the last one ended."""
    after_batch: int | None
    """The recorded batch before the gap; None when the query's first batches are missing."""
    start_offsets: Offsets
    end_offsets: Offsets
    reported_at: datetime | None = None
    """When ``before_batch`` was recorded: until then the gap could not be seen."""

    @property
    def records(self) -> int:
        """The records in the gap. How many of them were dropped is not known."""
        return sum(
            max(0, end - self.start_offsets.get(topic, {}).get(p, 0))
            for topic, ends in self.end_offsets.items()
            for p, end in ends.items()
        )


def gap_between(previous_end: Offsets | None, start: Offsets | None) -> tuple[Offsets, Offsets]:
    """The offsets between a recorded batch's end and the next one's start, ``[from, to)``
    per partition (equal where nothing is missing). No previous batch, or a partition it
    did not have yet, counts from offset 0; no start is a query's first batch: no gap."""
    ends = previous_end or {}
    begin: Offsets = {}
    to: Offsets = {}
    for topic, partitions in (start or {}).items():
        to[topic] = dict(partitions)
        begin[topic] = {p: min(ends.get(topic, {}).get(p, 0), o) for p, o in partitions.items()}
    return begin, to


def covers(window: PassWindow, batch: OffsetSpan) -> bool:
    """Whether the pass read every offset the batch read (and judged the same query).

    A batch recorded before offsets were (no end offsets) is never covered. One
    with end offsets and no start (Spark reports none for a query's first batch)
    is taken to start at offset 0, the most a pass must have read to cover it.
    A partition the batch read nothing from (start = end) needs nothing.

    A pass vouches only for batches recorded before it finished: its window was
    bounded by offsets already committed. Offsets alone cannot tell a batch of a
    recreated topic, whose offsets restart, from one the pass really read.
    """
    if window.query != batch.query or batch.end_offsets is None:
        return False
    if (
        window.finished_at is not None
        and batch.reported_at is not None
        and batch.reported_at > window.finished_at
    ):
        return False
    starts = batch.start_offsets or {}
    for topic, ends in batch.end_offsets.items():
        pass_start = window.start_offsets.get(topic)
        pass_end = window.end_offsets.get(topic)
        for partition, end in ends.items():
            begin = starts.get(topic, {}).get(partition, 0)
            if begin >= end:
                continue
            if pass_start is None or pass_end is None:
                return False
            if pass_start.get(partition, sys.maxsize) > begin or pass_end.get(partition, -1) < end:
                return False
    return True


def uncovered[S: OffsetSpan](batches: Iterable[S], passes: Sequence[PassWindow]) -> list[S]:
    """The batches with dropped rows, or the recording gaps, that no pass has covered."""
    return [b for b in batches if not any(covers(p, b) for p in passes)]


class StreamLossError(RuntimeError):
    """At least one stream_loss check failed (raised after the checks were recorded)."""


@dataclass(frozen=True, slots=True)
class Thresholds:
    max_dropped_rows: int = 0
    max_rejected_fraction: float = 0.001

    @classmethod
    def from_settings(cls, settings: Settings) -> Thresholds:
        return cls(settings.stream_max_dropped_rows, settings.stream_max_rejected_fraction)


@dataclass(frozen=True, slots=True)
class WindowCounts:
    """One query's loss counters summed over the batches in the window."""

    query: str
    batches: int
    input_rows: int
    dropped_by_watermark: int
    malformed_rows: int
    future_rows: int
    canary_rows: int
    first_batch_at: datetime | None = None
    last_batch_at: datetime | None = None
    covered_dropped: int = 0
    """Dropped rows in batches a reconciliation pass has read and settled."""
    still_missing: int = 0
    """Events a pass in the window found missing that are still not in the table."""
    passes: int = 0
    """Reconciliation passes of this query in the window."""
    gaps: int = 0
    """Recording gaps no pass has covered."""
    gap_records: int = 0
    """Records read in them, of which an unknown number were dropped."""
    covered_gaps: int = 0
    """Recording gaps a reconciliation pass has read and settled."""

    @property
    def rejected_rows(self) -> int:
        return self.malformed_rows + self.future_rows

    @property
    def uncovered_dropped(self) -> int:
        return self.dropped_by_watermark - self.covered_dropped


def evaluate(
    counts: WindowCounts,
    thresholds: Thresholds,
    *,
    window: timedelta,
    now: datetime,
) -> CheckResult:
    """The check for one query's window (pure)."""
    rejected_fraction = counts.rejected_rows / counts.input_rows if counts.input_rows else 0.0
    reasons = []
    if counts.uncovered_dropped > thresholds.max_dropped_rows:
        covered = (
            f" and not covered by a reconciliation pass ({counts.covered_dropped} covered)"
            if counts.passes
            else ""
        )
        reasons.append(
            f"{counts.uncovered_dropped} rows dropped by the watermark{covered}"
            f" (allowed {thresholds.max_dropped_rows})"
        )
    if counts.gaps:
        reasons.append(
            f"{counts.gap_records} records were read in batches whose loss counters were"
            f" never recorded ({counts.gaps} gap{'s' if counts.gaps > 1 else ''} in the recorded"
            " offsets) and no reconciliation pass has covered them"
        )
    if counts.still_missing:
        reasons.append(
            f"{counts.still_missing} events a reconciliation pass found missing"
            " are still not in the table"
        )
    if rejected_fraction > thresholds.max_rejected_fraction:
        reasons.append(
            f"{counts.rejected_rows} of {counts.input_rows} records rejected"
            f" ({rejected_fraction:.3%}, allowed {thresholds.max_rejected_fraction:.3%})"
        )
    status: CheckStatus = "fail" if reasons else "pass"
    return CheckResult(
        check_name=f"{CHECK_TYPE}_{counts.query}",
        check_type=CHECK_TYPE,
        target=TARGETS.get(counts.query, counts.query),
        status=status,
        failures=counts.uncovered_dropped
        + counts.gaps
        + counts.still_missing
        + counts.rejected_rows,
        details={
            "message": "; ".join(reasons) if reasons else None,
            "window_hours": window.total_seconds() / 3600,
            "batches": counts.batches,
            "input_rows": counts.input_rows,
            "dropped_by_watermark": counts.dropped_by_watermark,
            "covered_dropped": counts.covered_dropped,
            "uncovered_dropped": counts.uncovered_dropped,
            "recording_gaps": counts.gaps,
            "recording_gap_records": counts.gap_records,
            "covered_recording_gaps": counts.covered_gaps,
            "reconcile_passes": counts.passes,
            "still_missing": counts.still_missing,
            "malformed_rows": counts.malformed_rows,
            "future_rows": counts.future_rows,
            "canary_rows": counts.canary_rows,
            "rejected_fraction": round(rejected_fraction, 6),
            "max_dropped_rows": thresholds.max_dropped_rows,
            "max_rejected_fraction": thresholds.max_rejected_fraction,
        },
        started_at=counts.first_batch_at,
        finished_at=now,
    )


def dropped_batches(
    conn: psycopg.Connection[TupleRow], start: datetime, end: datetime
) -> list[DroppedBatch]:
    """The batches committed in ``[start, end]`` that dropped rows as late."""
    rows = conn.execute(DROPPED_SQL, (start, end)).fetchall()
    return [
        DroppedBatch(
            query=str(r[0]),
            batch_id=int(r[1]),
            dropped=int(r[2]),
            start_offsets=_offsets(r[3]),
            end_offsets=_offsets(r[4]),
            committed_at=r[5] if isinstance(r[5], datetime) else None,
            reported_at=r[6] if isinstance(r[6], datetime) else None,
        )
        for r in rows
    ]


def recording_gaps(
    conn: psycopg.Connection[TupleRow], start: datetime, end: datetime
) -> list[RecordingGap]:
    """The gaps before each batch committed in ``[start, end]``, per query, within its
    current streaming query. The window's first batch is compared with the last one
    recorded before the window, so the window's edge is never a gap; with none, the
    query's first batches are missing and the gap starts at offset 0."""
    gaps = []
    for r in conn.execute(CHAIN_SQL, (start, end)).fetchall():
        query, batch_id, query_id = str(r[0]), int(r[1]), r[2]
        previous_id, previous_end = r[5], r[6]
        if previous_id is None:
            before = conn.execute(BEFORE_SQL, (query, batch_id, query_id)).fetchone()
            if before is not None:
                previous_id, previous_end = before
        begin, to = gap_between(_offsets(previous_end), _offsets(r[3]))
        gap = RecordingGap(
            query=query,
            before_batch=batch_id,
            after_batch=None if previous_id is None else int(previous_id),
            start_offsets=begin,
            end_offsets=to,
            reported_at=r[4] if isinstance(r[4], datetime) else None,
        )
        if gap.records:
            gaps.append(gap)
    return gaps


def pass_windows(conn: psycopg.Connection[TupleRow], since: datetime) -> list[PassWindow]:
    """Every reconciliation pass that finished at or after ``since``."""
    windows = []
    for r in conn.execute(PASSES_SQL, (since,)).fetchall():
        start, end = _offsets(r[2]), _offsets(r[3])
        if start is not None and end is not None:
            finished = r[4] if isinstance(r[4], datetime) else None
            windows.append(PassWindow(int(r[0]), str(r[1]), start, end, finished))
    return windows


def _offsets(value: object) -> Offsets | None:
    """A jsonb offsets column as :data:`Offsets` (None when NULL or not that shape)."""
    if not isinstance(value, dict):
        return None
    out: Offsets = {}
    for topic, partitions in value.items():
        if not isinstance(partitions, dict):
            return None
        out[str(topic)] = {str(p): int(o) for p, o in partitions.items()}
    return out


def window_counts(conninfo: str, start: datetime, end: datetime) -> list[WindowCounts]:
    """Per query, the loss counters of the batches committed in ``[start, end]``, with
    the dropped rows reconciliation passes have covered and the events they left missing."""
    ensure_schema(conninfo, "ops.sql")
    with psycopg.connect(conninfo, autocommit=True) as conn:
        rows = conn.execute(WINDOW_SQL, (start, end)).fetchall()
        dropped = dropped_batches(conn, start, end)
        gaps = recording_gaps(conn, start, end)
        passes = pass_windows(conn, start)
        exists = conn.execute("SELECT to_regclass('raw.recentchange') IS NOT NULL").fetchone()
        missing: dict[str, int] = {}
        if exists and exists[0]:
            for query, n in conn.execute(STILL_MISSING_SQL, (start, end)).fetchall():
                missing[str(query)] = int(n)
    left = uncovered(dropped, passes)
    open_gaps = uncovered(gaps, passes)
    covered: dict[str, int] = {}
    for b in dropped:
        covered[b.query] = covered.get(b.query, 0) + b.dropped
    for b in left:
        covered[b.query] -= b.dropped
    return [
        WindowCounts(
            query=str(r[0]),
            batches=int(r[1]),
            input_rows=int(r[2]),
            dropped_by_watermark=int(r[3]),
            malformed_rows=int(r[4]),
            future_rows=int(r[5]),
            canary_rows=int(r[6]),
            first_batch_at=r[7] if isinstance(r[7], datetime) else None,
            last_batch_at=r[8] if isinstance(r[8], datetime) else None,
            covered_dropped=covered.get(str(r[0]), 0),
            still_missing=missing.get(str(r[0]), 0),
            passes=sum(1 for p in passes if p.query == str(r[0])),
            gaps=sum(1 for g in open_gaps if g.query == str(r[0])),
            gap_records=sum(g.records for g in open_gaps if g.query == str(r[0])),
            covered_gaps=sum(1 for g in gaps if g.query == str(r[0]))
            - sum(1 for g in open_gaps if g.query == str(r[0])),
        )
        for r in rows
    ]


def uncovered_spans(
    conninfo: str, start: datetime, end: datetime, query: str = "warehouse"
) -> list[DroppedBatch | RecordingGap]:
    """What a pass still has to read for ``query`` in ``[start, end]``: the batches with
    dropped rows, and the recording gaps, that no pass has covered."""
    ensure_schema(conninfo, "ops.sql")
    with psycopg.connect(conninfo, autocommit=True) as conn:
        spans: list[DroppedBatch | RecordingGap] = [
            *dropped_batches(conn, start, end),
            *recording_gaps(conn, start, end),
        ]
        passes = pass_windows(conn, start)
    return uncovered((s for s in spans if s.query == query), passes)


def check_stream(
    settings: Settings, run_id: str, *, now: datetime | None = None, raise_on_fail: bool = True
) -> list[CheckResult]:
    """Evaluate and record the window's checks; raise :class:`StreamLossError` if one
    failed (after recording it), unless ``raise_on_fail`` is false."""
    now = now or datetime.now(UTC)
    window = timedelta(hours=settings.stream_check_window_hours)
    thresholds = Thresholds.from_settings(settings)
    checks = [
        evaluate(c, thresholds, window=window, now=now)
        for c in window_counts(settings.pg_conninfo, now - window, now)
    ]
    record_checks(settings.pg_conninfo, run_id, checks, source=SOURCE)
    failed = [c for c in checks if c.status != "pass"]
    log.info("stream_loss.done", checks=len(checks), failed=len(failed), run_id=run_id)
    if failed and raise_on_fail:
        raise StreamLossError("; ".join(f"{c.check_name}: {c.details['message']}" for c in failed))
    return checks


def summary(checks: Sequence[CheckResult]) -> list[dict[str, object]]:
    """The checks as plain dicts (for the CLI and the benchmark's result files)."""
    return [
        {"check": c.check_name, "status": c.status, "target": c.target, **c.details} for c in checks
    ]
