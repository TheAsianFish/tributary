"""Idempotent PostgreSQL sink for ``raw.recentchange``.

Each partition of a micro-batch is copied into a transaction-local staging
table and moved with ``INSERT ... ON CONFLICT (event_id) DO NOTHING`` in one
transaction. A replayed micro-batch, a batch whose partitions committed only in
part, or repeated ids inside one batch therefore never produce duplicate rows:
the primary key, not Spark's state, is what makes delivery effectively once.

The module imports no pyspark at runtime so it is usable and testable without a JVM.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterable, Iterator, Sequence
from datetime import UTC, datetime
from functools import partial
from importlib.resources import files
from typing import TYPE_CHECKING, Literal, NamedTuple, Protocol

import psycopg
import structlog
from psycopg import sql
from psycopg.rows import TupleRow
from psycopg.types.json import Jsonb

from tributary.events import COLUMNS

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

Connection = psycopg.Connection[TupleRow]

TABLE = sql.Identifier("raw", "recentchange")
STAGE = sql.Identifier("recentchange_stage")
_COLUMN_LIST = sql.SQL(", ").join(sql.Identifier(c) for c in COLUMNS)

CREATE_STAGE = sql.SQL(
    "CREATE TEMP TABLE {stage} (LIKE {table} INCLUDING DEFAULTS) ON COMMIT DROP"
).format(stage=STAGE, table=TABLE)
COPY_STAGE = sql.SQL("COPY {stage} ({cols}) FROM STDIN").format(stage=STAGE, cols=_COLUMN_LIST)
INSERT_FROM_STAGE = sql.SQL(
    "INSERT INTO {table} ({cols}) SELECT {cols} FROM {stage} ON CONFLICT (event_id) DO NOTHING"
).format(table=TABLE, cols=_COLUMN_LIST, stage=STAGE)

_TIMESTAMP_INDEXES = tuple(
    i for i, name in enumerate(COLUMNS) if name in ("event_ts", "emitted_at", "kafka_ts")
)
_EVENT_TS = COLUMNS.index("event_ts")

RECORD_PROGRESS = sql.SQL(
    "INSERT INTO ops.stream_progress (query, batch_id, max_event_ts, rows, inserted)"
    " VALUES (%s, %s, %s, %s, %s)"
    " ON CONFLICT (query, batch_id) DO UPDATE SET max_event_ts = EXCLUDED.max_event_ts,"
    " rows = EXCLUDED.rows, inserted = EXCLUDED.inserted, committed_at = clock_timestamp()"
)

RECORD_HEALTH = sql.SQL(
    "INSERT INTO ops.stream_progress (query, batch_id, input_rows, dropped_by_watermark,"
    " malformed_rows, future_rows, canary_rows, watermark, start_offsets, end_offsets,"
    " query_id, reported_at)"
    " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, clock_timestamp())"
    " ON CONFLICT (query, batch_id) DO UPDATE SET input_rows = EXCLUDED.input_rows,"
    " dropped_by_watermark = EXCLUDED.dropped_by_watermark,"
    " malformed_rows = EXCLUDED.malformed_rows, future_rows = EXCLUDED.future_rows,"
    " canary_rows = EXCLUDED.canary_rows, watermark = EXCLUDED.watermark,"
    " start_offsets = EXCLUDED.start_offsets, end_offsets = EXCLUDED.end_offsets,"
    " query_id = EXCLUDED.query_id,"
    " reported_at = EXCLUDED.reported_at"
)

Offsets = dict[str, dict[str, int]]
"""Kafka offsets as Spark writes them: topic, then partition (a string), then offset."""

log = structlog.get_logger("tributary.stream.sink")


class BatchHealth(NamedTuple):
    """What one micro-batch lost before the sink: late rows and rejected records by reason."""

    query: str
    batch_id: int
    input_rows: int
    dropped_by_watermark: int
    malformed_rows: int
    future_rows: int
    canary_rows: int
    watermark: datetime | None
    start_offsets: Offsets | None = None
    """Where the batch began in the topic; None for a source that is not Kafka."""
    end_offsets: Offsets | None = None
    """Where it ended (exclusive): everything below is behind the batch's commit."""
    query_id: str | None = None
    """The streaming query's id, which a reset checkpoint changes."""

    @property
    def rejected_rows(self) -> int:
        return self.malformed_rows + self.future_rows


def record_health(conninfo: str, health: BatchHealth) -> None:
    """Upsert a batch's loss counters into ``ops.stream_progress`` (beside the sink's row)."""
    with psycopg.connect(conninfo, autocommit=True) as conn:
        conn.execute(
            RECORD_HEALTH,
            (
                health.query,
                health.batch_id,
                health.input_rows,
                health.dropped_by_watermark,
                health.malformed_rows,
                health.future_rows,
                health.canary_rows,
                health.watermark,
                Jsonb(health.start_offsets) if health.start_offsets is not None else None,
                Jsonb(health.end_offsets) if health.end_offsets is not None else None,
                health.query_id,
            ),
        )


class SinkResult(NamedTuple):
    """Outcome of one write: rows offered, rows inserted, seconds spent, newest event time."""

    rows: int
    inserted: int
    seconds: float
    max_event_ts: datetime | None = None


Step = Literal["batch_started", "partition_committed", "partitions_committed", "progress_recorded"]
"""The states of one batch between the sink's own writes, in order: nothing written; one
partition's transaction committed; every partition committed; the batch's row in
``ops.stream_progress`` written (what is left is Spark's commit)."""


class StepHook(Protocol):
    """Called as a batch reaches each :data:`Step` (``make bench-crash`` traces and kills here).

    ``partition_committed`` is called on the Spark worker that wrote the partition, with
    its result, so the hook must be picklable; the others run on the driver.
    """

    def __call__(self, step: Step, batch_id: int, result: SinkResult | None = None) -> None: ...


def ensure_schema(conninfo: str, script: str = "raw.sql") -> None:
    """Run one of the package's idempotent DDL scripts (default: the landing table)."""
    ddl = files("tributary").joinpath("sql", script).read_bytes()
    with psycopg.connect(conninfo) as conn:
        conn.execute(ddl)


def write_rows(conn: Connection, rows: Iterable[Sequence[object]]) -> SinkResult:
    """Insert rows (in :data:`~tributary.events.COLUMNS` order) in one transaction.

    Rows whose ``event_id`` already exists, in the table or earlier in ``rows``,
    are skipped; ``inserted`` counts only new rows. An empty input touches nothing.
    """
    if conn.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
        # Inside an open transaction conn.transaction() is a savepoint, and the
        # ON COMMIT DROP staging table would outlive it.
        raise ValueError("write_rows needs a connection with no open transaction")
    start = time.perf_counter()
    it = iter(rows)
    first = next(it, None)
    if first is None:
        return SinkResult(0, 0, 0.0)
    count = 0
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(CREATE_STAGE)
        with cur.copy(COPY_STAGE) as copy:
            copy.write_row(first)
            count = 1
            for row in it:
                copy.write_row(row)
                count += 1
        cur.execute(INSERT_FROM_STAGE)
        inserted = cur.rowcount
    return SinkResult(count, inserted, time.perf_counter() - start)


def adapt_row(row: Sequence[object]) -> tuple[object, ...]:
    """Make the timestamps of a Spark row timezone-aware (UTC).

    PySpark hands ``TimestampType`` values to Python as naive datetimes in the
    worker's local time zone; ``astimezone`` interprets them the same way.
    """
    values = list(row)
    for i in _TIMESTAMP_INDEXES:
        value = values[i]
        if isinstance(value, datetime) and value.tzinfo is None:
            values[i] = value.astimezone(UTC)
    return tuple(values)


_connections: dict[str, Connection] = {}


def _connection(conninfo: str) -> Connection:
    """A connection cached per process (Spark reuses its Python workers)."""
    conn = _connections.get(conninfo)
    if conn is None or conn.closed or conn.broken:
        conn = psycopg.connect(conninfo)
        _connections[conninfo] = conn
    return conn


def _discard(conninfo: str) -> None:
    conn = _connections.pop(conninfo, None)
    if conn is not None:
        conn.close()


def write_partition(
    conninfo: str, on_commit: Callable[[SinkResult], None] | None = None
) -> Callable[[Iterable[Sequence[object]]], Iterator[SinkResult]]:
    """Build the ``mapPartitions`` function that writes one partition.

    The partition is materialised (it is bounded by ``maxOffsetsPerTrigger``) so
    that a write failing on a dropped connection can be retried once on a fresh
    one; the retry is safe because the write is idempotent. Empty partitions do
    not open a connection. Yields exactly one :class:`SinkResult`. ``on_commit``
    is called with it once the partition's transaction has committed.
    """

    def write(rows: Iterable[Sequence[object]]) -> Iterator[SinkResult]:
        batch = [adapt_row(row) for row in rows]
        if not batch:
            yield SinkResult(0, 0, 0.0)
            return
        try:
            result = write_rows(_connection(conninfo), batch)
        except psycopg.OperationalError:
            _discard(conninfo)
            result = write_rows(_connection(conninfo), batch)
        times = [ts for row in batch if isinstance(ts := row[_EVENT_TS], datetime)]
        result = result._replace(max_event_ts=max(times, default=None))
        if on_commit is not None:
            on_commit(result)
        yield result

    return write


def discard_partition() -> Callable[[Iterable[Sequence[object]]], Iterator[SinkResult]]:
    """Like :func:`write_partition` up to the write, which it skips.

    The rows still cross from the JVM to a Python worker, are materialised and
    adapted, so a job with this sink costs everything the PostgreSQL sink
    costs except the database: the benchmark's "Spark plus Python" ceiling.
    """

    def discard(rows: Iterable[Sequence[object]]) -> Iterator[SinkResult]:
        batch = [adapt_row(row) for row in rows]
        times = [ts for row in batch if isinstance(ts := row[_EVENT_TS], datetime)]
        yield SinkResult(len(batch), 0, 0.0, max(times, default=None))

    return discard


class PostgresSink:
    """``foreachBatch`` function: write a micro-batch from one connection per partition.

    The batch is written by a single action, so the plan (Kafka read, parse,
    dedup) runs once and the dedup state for the batch is committed even when
    the batch is empty. ``sink_ms`` times that action, which includes the
    upstream stage; ``db_ms_max`` is the slowest partition's time in PostgreSQL.

    Once every partition has committed, the batch's newest event time goes to
    ``ops.stream_progress``: until then some of its rows may not be visible,
    so the table's own ``max(event_ts)`` is not a safe "landed up to" mark.
    """

    def __init__(
        self,
        conninfo: str,
        query: str = "warehouse",
        *,
        discard: bool = False,
        on_step: StepHook | None = None,
    ) -> None:
        self._conninfo = conninfo
        self._query = query
        self._on_step = on_step
        # discard=True: the benchmark's python sink (rows reach the workers, none are written).
        self._discard = discard
        # foreachBatch runs on a py4j callback thread, which does not inherit contextvars.
        self._log = log.bind(**structlog.contextvars.get_contextvars())

    def __call__(self, batch_df: DataFrame, batch_id: int) -> None:
        start = time.perf_counter()
        on_step = self._on_step
        if on_step is not None:
            on_step("batch_started", batch_id)
        partition = (
            discard_partition()
            if self._discard
            else write_partition(
                self._conninfo,
                partial(on_step, "partition_committed", batch_id) if on_step else None,
            )
        )
        results: list[SinkResult] = batch_df.select(*COLUMNS).rdd.mapPartitions(partition).collect()
        sink_ms = (time.perf_counter() - start) * 1000
        if on_step is not None:
            on_step("partitions_committed", batch_id)
        rows = sum(r.rows for r in results)
        if rows == 0:
            self._log.debug("sink.batch_empty", batch_id=batch_id, partitions=len(results))
            return
        inserted = sum(r.inserted for r in results)
        self._log.info(
            "sink.batch",
            batch_id=batch_id,
            rows=rows,
            inserted=inserted,
            duplicates_skipped=rows - inserted,
            partitions=len(results),
            sink_ms=round(sink_ms, 1),
            db_ms_max=round(max(r.seconds for r in results) * 1000, 1),
        )
        newest = max((r.max_event_ts for r in results if r.max_event_ts is not None), default=None)
        if newest is not None and not self._discard:
            conn = _connection(self._conninfo)
            with conn.transaction(), conn.cursor() as cur:
                cur.execute(RECORD_PROGRESS, (self._query, batch_id, newest, rows, inserted))
            if on_step is not None:
                on_step("progress_recorded", batch_id)
