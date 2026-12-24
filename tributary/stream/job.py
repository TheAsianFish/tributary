"""The Spark Structured Streaming job: Kafka to ``raw.recentchange`` and the Iceberg lake.

One application, two streaming queries over the same topic, each with its own
Kafka consumer and checkpoint: ``warehouse`` (PostgreSQL, see ``sink.py``) and,
unless ``TRIBUTARY_LAKE_ENABLED=false``, ``lake`` (Iceberg, see ``lake.py``).
"""

from __future__ import annotations

import contextlib
import json
import signal
import threading
from datetime import datetime
from types import FrameType
from typing import TYPE_CHECKING, override

import structlog
from pyspark.errors import StreamingQueryException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming.listener import StreamingQueryListener
from pyspark.sql.streaming.query import StreamingQuery

from tributary.stream.lake import catalog_conf, start_lake_query
from tributary.stream.parse import OBSERVATION, deduplicate, parse_events
from tributary.stream.sink import (
    BatchHealth,
    Offsets,
    PostgresSink,
    StepHook,
    ensure_schema,
    record_health,
)

if TYPE_CHECKING:
    from pyspark.sql.streaming.listener import (
        QueryProgressEvent,
        QueryStartedEvent,
        QueryTerminatedEvent,
        StreamingQueryProgress,
    )

    from tributary.config import Settings

QUERY_NAME = "warehouse"
ROCKSDB_PROVIDER = "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
_DURATIONS = ("addBatch", "latestOffset", "queryPlanning", "walCommit", "triggerExecution")

log = structlog.get_logger("tributary.stream.job")


def build_session(settings: Settings) -> SparkSession:
    """Create the Spark session for the stream job.

    State lives in RocksDB rather than the default JVM-heap store. The dedup
    operator keeps one key per event id until the watermark (newest event time
    minus the delay) passes its event time plus the delay, so state spans about
    twice the delay of event time, whatever the replay speed: 27,952 keys once
    the 50,000-event sample (~23 events/s) has settled with a 10-minute delay,
    up to 30,827 while batches are still arriving.
    The heap store would cope with that, but it snapshots the whole map and
    competes with the job for heap as the delay or the rate grows; RocksDB keeps
    state off-heap and changelog checkpointing writes only each batch's changes.
    The provider is fixed for the lifetime of a checkpoint, so it is chosen up front.
    """
    builder = (
        SparkSession.builder.appName("tributary-stream")
        .master(settings.spark_master)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(settings.topic_partitions))
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.streaming.stateStore.providerClass", ROCKSDB_PROVIDER)
        .config("spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled", "true")
    )
    if settings.lake_enabled:
        for key, value in catalog_conf(settings).items():
            builder = builder.config(key, value)
    if settings.spark_packages:
        builder = builder.config("spark.jars.packages", settings.spark_packages)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def kafka_source(
    spark: SparkSession, settings: Settings, max_offsets: int | None = None
) -> DataFrame:
    """Subscribe to the topic from the earliest offset, bounded per trigger.

    ``failOnDataLoss`` stays true: if offsets the checkpoint expects have been
    deleted by retention or the topic was recreated, silently skipping them
    would turn "no loss" into an unverifiable claim. Failing the query makes
    the loss visible; recovery is a deliberate reset of the checkpoint.
    """
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap)
        .option("subscribe", settings.topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", str(max_offsets or settings.max_offsets_per_trigger))
        .option("failOnDataLoss", "true")
        .load()
    )


def parsed_events(
    spark: SparkSession, settings: Settings, max_offsets: int | None = None
) -> DataFrame:
    """A fresh Kafka source, parsed and deduplicated: the input of either query.

    Each call builds its own source, so each query runs its own consumer and
    keeps its own offsets and dedup state in its own checkpoint.
    """
    source = kafka_source(spark, settings, max_offsets)
    return deduplicate(parse_events(source, settings.future_skew_s), settings.watermark_delay)


def warn_if_skew_unsafe(settings: Settings) -> bool:
    """Warn when the skew bound is not below the watermark delay; True if it is not.

    An accepted event ``S`` seconds ahead of its record time moves the watermark
    to ``clock + S - delay``. With ``S`` at or above the delay that is past the
    clock, so every later real event is dropped as late until the clock catches up.
    """
    bound, delay = settings.future_skew_s, settings.watermark_delay_s
    if bound < delay:
        return False
    log.warning(
        "stream.skew_bound_unsafe",
        max_future_skew_s=bound,
        watermark_delay_s=delay,
        hint="one record this far ahead puts the watermark past the clock",
    )
    return True


def warn_if_discarding(settings: Settings) -> bool:
    """Warn when the warehouse query will drop every row; True if it will.

    A discarding sink still commits offsets to its checkpoint, so switching back
    to ``postgres`` on the same checkpoint never replays what it dropped. That is
    right for a benchmark's throwaway checkpoint and silent data loss anywhere else.
    """
    if settings.stream_sink == "postgres":
        return False
    log.warning(
        "stream.sink_discards_rows",
        sink=settings.stream_sink,
        checkpoint=str(settings.checkpoint_dir),
        hint="benchmark only: offsets this checkpoint commits are never written to PostgreSQL",
    )
    return True


def start_warehouse_query(
    spark: SparkSession,
    settings: Settings,
    *,
    available_now: bool = False,
    on_step: StepHook | None = None,
) -> StreamingQuery:
    """Start Kafka, parse, dedup, PostgreSQL as the ``warehouse`` query.

    ``settings.stream_sink`` swaps the write for the benchmark's stage ceilings:
    ``python`` hands every row to the Python workers and drops it, ``noop`` is
    Spark's own sink (the rows never leave the JVM). Neither lands anything.
    ``on_step`` is the sink's (see :class:`~tributary.stream.sink.StepHook`).
    """
    warn_if_discarding(settings)
    events = parsed_events(spark, settings)
    stream = events.writeStream.queryName(QUERY_NAME)
    if settings.stream_sink == "noop":
        stream = stream.format("noop")
    else:
        discard = settings.stream_sink == "python"
        stream = stream.foreachBatch(
            PostgresSink(settings.pg_conninfo, QUERY_NAME, discard=discard, on_step=on_step)
        )
    writer = stream.option("checkpointLocation", str(settings.checkpoint_dir))
    if available_now:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=settings.trigger_interval)
    return writer.start()


def _watermark(raw: str | None) -> datetime | None:
    """The progress report's watermark (ISO text); None before the first one is set."""
    if not raw:
        return None
    value = datetime.fromisoformat(raw)
    return None if value.timestamp() <= 0 else value


def batch_health(p: StreamingQueryProgress) -> BatchHealth:
    """A progress report's loss counters: late rows dropped by the state operators,
    rejected records from the parser's observed metric (absent counts are 0), and
    the batch's Kafka offsets when the query reads one topic."""
    row = p.observedMetrics.get(OBSERVATION)
    observed = row.asDict() if row is not None else {}

    def count(name: str) -> int:
        return int(observed.get(name) or 0)

    source = p.sources[0] if len(p.sources) == 1 else None
    return BatchHealth(
        query=p.name or "",
        batch_id=p.batchId,
        input_rows=p.numInputRows,
        dropped_by_watermark=sum(int(s.numRowsDroppedByWatermark) for s in p.stateOperators),
        malformed_rows=count("malformed_rows"),
        future_rows=count("future_rows"),
        canary_rows=count("canary_rows"),
        watermark=_watermark(p.eventTime.get("watermark")),
        start_offsets=kafka_offsets(source.startOffset) if source else None,
        end_offsets=kafka_offsets(source.endOffset) if source else None,
        query_id=str(p.id) if p.id else None,
    )


def kafka_offsets(raw: str | None) -> Offsets | None:
    """A progress report's Kafka offsets (``{"topic": {"0": 12, ...}}``); None for any other
    source's offsets (a file source reports ``{"logOffset": n}``) or none at all."""
    parsed = _offsets(raw)
    if not isinstance(parsed, dict) or not parsed:
        return None
    out: Offsets = {}
    for topic, partitions in parsed.items():
        if not isinstance(partitions, dict) or not partitions:
            return None
        if not all(isinstance(o, int) and not isinstance(o, bool) for o in partitions.values()):
            return None
        out[str(topic)] = {str(k): int(v) for k, v in partitions.items()}
    return out


class ProgressLogger(StreamingQueryListener):
    """Log one structured line per query lifecycle event and micro-batch.

    With a ``conninfo`` it also writes each batch's loss counters (see
    :func:`batch_health`) to ``ops.stream_progress``, which the ``stream_loss``
    check reads. Batches that read nothing are not recorded. A failed write is
    logged and never stops the query: the counters are also in the log line.
    """

    def __init__(self, conninfo: str | None = None, *, warehouse_writes: bool = True) -> None:
        # Listener callbacks run on a py4j thread, which does not inherit contextvars.
        self._log = log.bind(**structlog.contextvars.get_contextvars())
        self._conninfo = conninfo
        # A discarding sink (the scaling benchmark's) lands nothing, so its offsets
        # must never tell a reconciliation pass that the warehouse holds them.
        self._warehouse_writes = warehouse_writes

    @override
    def onQueryStarted(self, event: QueryStartedEvent) -> None:
        self._log.info("stream.started", query=event.name, id=str(event.id), run=str(event.runId))

    @override
    def onQueryProgress(self, event: QueryProgressEvent) -> None:
        p = event.progress
        self._log.info(
            "stream.progress",
            query=p.name,
            batch_id=p.batchId,
            input_rows=p.numInputRows,
            input_rows_per_s=round(p.inputRowsPerSecond, 1),
            processed_rows_per_s=round(p.processedRowsPerSecond, 1),
            duration_ms={k: p.durationMs[k] for k in _DURATIONS if k in p.durationMs},
            watermark=p.eventTime.get("watermark"),
            state=[
                {
                    "operator": s.operatorName,
                    "rows_total": s.numRowsTotal,
                    "rows_dropped_by_watermark": s.numRowsDroppedByWatermark,
                    "rows_removed": s.numRowsRemoved,
                }
                for s in p.stateOperators
            ],
            observed={name: row.asDict() for name, row in p.observedMetrics.items()},
            sources=[
                {
                    "start": _offsets(s.startOffset),
                    "end": _offsets(s.endOffset),
                    "latest": _offsets(s.latestOffset),
                }
                for s in p.sources
            ],
        )
        if self._conninfo is None or p.numInputRows == 0:
            return
        health = batch_health(p)
        if health.query == QUERY_NAME and not self._warehouse_writes:
            health = health._replace(start_offsets=None, end_offsets=None)
        try:
            record_health(self._conninfo, health)
        except Exception as exc:  # any database error: the query must keep running
            self._log.warning("stream.health_not_recorded", batch_id=p.batchId, error=str(exc))

    @override
    def onQueryTerminated(self, event: QueryTerminatedEvent) -> None:
        if event.exception:
            self._log.error("stream.terminated", id=str(event.id), exception=event.exception)
        else:
            self._log.info("stream.terminated", id=str(event.id))


def _offsets(raw: str | None) -> object:
    """Kafka offsets arrive as a JSON string; log them as an object."""
    if raw is None:
        return None
    try:
        parsed: object = json.loads(raw)
    except ValueError:
        return raw
    return parsed


def start_queries(
    spark: SparkSession, settings: Settings, *, available_now: bool = False
) -> list[StreamingQuery]:
    """Start the warehouse query and, when the lake is enabled, the lake query."""
    queries = [start_warehouse_query(spark, settings, available_now=available_now)]
    if settings.lake_enabled:
        events = parsed_events(spark, settings, settings.lake_max_offsets_per_trigger)
        queries.append(start_lake_query(spark, events, settings, available_now=available_now))
    return queries


def supervise(queries: list[StreamingQuery], stop: threading.Event) -> None:
    """Wait until every query has finished, one has failed, or ``stop`` is set.

    If one query fails the others are stopped and its exception is raised: the
    process exits non-zero, Compose restarts it, and both queries resume from
    their checkpoints. Keeping one sink running while the other is down would
    only widen the gap the reconciliation check then reports.
    """
    try:
        while not stop.is_set() and any(q.isActive for q in queries):
            for q in queries:
                # Raises StreamingQueryException once q has failed.
                q.awaitTermination(1)
    finally:
        for q in queries:
            if q.isActive:
                q.stop()
        for q in queries:
            with contextlib.suppress(StreamingQueryException):
                q.awaitTermination()
    # The last query can fail after its wait timed out and before the loop
    # re-checks isActive; the loop then ends normally and the error is only here.
    for q in queries:
        error = q.exception()
        if error is not None:
            raise error


def run(settings: Settings, *, available_now: bool = False) -> None:
    """Run the queries until they end, one fails, or SIGTERM/SIGINT stops them.

    Stopping interrupts the micro-batches in flight; they are redone on restart
    from the checkpoints, and each sink absorbs the replay (the primary key in
    PostgreSQL, the committed-batch check in Iceberg).
    """
    from tributary.ingest.producer import ensure_topic

    ensure_topic(settings.kafka_bootstrap, settings.topic, settings.topic_partitions)
    ensure_schema(settings.pg_conninfo)
    ensure_schema(settings.pg_conninfo, "ops.sql")
    warn_if_skew_unsafe(settings)
    spark = build_session(settings)
    stop = threading.Event()

    def request_stop(signum: int, _frame: FrameType | None) -> None:
        log.info("stream.stop_requested", signal=signal.Signals(signum).name)
        stop.set()

    previous = {s: signal.signal(s, request_stop) for s in (signal.SIGTERM, signal.SIGINT)}
    try:
        spark.streams.addListener(
            ProgressLogger(
                settings.pg_conninfo, warehouse_writes=settings.stream_sink == "postgres"
            )
        )
        supervise(start_queries(spark, settings, available_now=available_now), stop)
    finally:
        for s, handler in previous.items():
            signal.signal(s, handler)
        spark.stop()
