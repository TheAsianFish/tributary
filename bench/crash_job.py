"""One attempt of the warehouse query for ``make bench-crash``, traced and killed on cue.

``python -m bench.crash_job '<spec>'`` builds the query with the stream job's own
functions (:func:`~tributary.stream.job.build_session`,
:func:`~tributary.stream.job.start_warehouse_query` with ``availableNow``, and its
progress listener), passes the sink a :class:`Tracer`, and runs until the topic is
drained or the tracer reaches its :class:`Kill`.

The tracer appends one JSON line per step to a file opened with ``O_APPEND``: the
driver's callback threads and the Spark workers write to the same trace. A kill is
SIGKILL to every process of the attempt. The driver's process group is not enough:
PySpark's worker daemon moves itself into a group of its own, and a worker that has
read its whole partition could still commit it after the JVM is gone. So every
process of an attempt carries an environment variable, and the kill finds them by it.
"""

from __future__ import annotations

import json
import os
import signal
import sys
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Literal, NoReturn, override

import psycopg

from tributary.stream.job import QUERY_NAME, ProgressLogger, build_session, start_warehouse_query
from tributary.stream.sink import SinkResult, Step

if TYPE_CHECKING:
    from pyspark.sql.streaming.listener import QueryProgressEvent

RUN_ENV = "TRIBUTARY_CRASH_RUN"
"""Marks every process of one attempt: the driver, its JVM and the Python workers."""
COUNTERS_WAIT_S = 20.0

TraceStep = Step | Literal["counters_due"]
"""The sink's steps, then the listener's: Spark has committed, no counter is written yet."""


@dataclass(frozen=True, slots=True)
class Kill:
    """Kill when ``batch`` reaches ``step`` (for a partition's commit, the ``nth`` one)."""

    step: TraceStep
    batch: int
    nth: int = 1


@dataclass(frozen=True, slots=True)
class Spec:
    """What one attempt needs: where to trace, which attempt it is, where to die."""

    trace: str
    attempt: int
    kill: Kill | None = None

    def dumps(self) -> str:
        return json.dumps(asdict(self))

    @classmethod
    def loads(cls, text: str) -> Spec:
        doc = json.loads(text)
        kill = Kill(**doc["kill"]) if doc["kill"] else None
        return cls(doc["trace"], int(doc["attempt"]), kill)


def marked_processes(run: str) -> list[int]:
    """The pids whose environment carries ``TRIBUTARY_CRASH_RUN=<run>``, zombies excluded
    (a zombie's environment reads as empty)."""
    needle = f"{RUN_ENV}={run}".encode()
    found = []
    for proc in Path("/proc").iterdir():
        if not proc.name.isdigit():
            continue
        try:
            if needle in (proc / "environ").read_bytes().split(b"\0"):
                found.append(int(proc.name))
        except OSError:  # gone, or another user's
            continue
    return found


def kill_marked(run: str) -> None:
    """SIGKILL every process of the attempt; this one, if it is one of them, last."""
    me = os.getpid()
    pids = marked_processes(run)
    for pid in (p for p in pids if p != me):
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            continue
    if me in pids:
        os.kill(me, signal.SIGKILL)


def append(trace: str, record: dict[str, object]) -> None:
    """One JSON line, in one ``write`` on an ``O_APPEND`` descriptor."""
    fd = os.open(trace, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    try:
        os.write(fd, (json.dumps(record) + "\n").encode())
    finally:
        os.close(fd)


def read_trace(trace: str | Path) -> list[dict[str, object]]:
    path = Path(trace)
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


class Tracer:
    """The sink's hook (picklable: it also runs on the Spark workers)."""

    def __init__(self, spec: Spec, conninfo: str, run: str) -> None:
        self.spec = spec
        self.conninfo = conninfo
        self.run = run

    def __call__(self, step: TraceStep, batch_id: int, result: SinkResult | None = None) -> None:
        record: dict[str, object] = {
            "t": time.time(),
            "attempt": self.spec.attempt,
            "event": step,
            "batch": batch_id,
        }
        if result is not None:
            from pyspark import TaskContext

            context = TaskContext.get()
            record["partition"] = context.partitionId() if context is not None else None
            record["rows"] = result.rows
            record["inserted"] = result.inserted
        append(self.spec.trace, record)
        if self._due(step, batch_id):
            self._die(step, batch_id)

    def _due(self, step: TraceStep, batch_id: int) -> bool:
        kill = self.spec.kill
        if kill is None or (kill.step, kill.batch) != (step, batch_id):
            return False
        seen = sum(
            1
            for r in read_trace(self.spec.trace)
            if (r["attempt"], r["event"], r["batch"]) == (self.spec.attempt, step, batch_id)
        )
        return seen == kill.nth

    def _die(self, step: TraceStep, batch_id: int) -> NoReturn:
        # The previous batch's counters are written by another thread and can still be on
        # their way here. Waiting for them leaves one write missing per point, not two.
        waited = self._wait_for_counters(batch_id - 1) if batch_id else 0.0
        append(
            self.spec.trace,
            {
                "t": time.time(),
                "attempt": self.spec.attempt,
                "event": "kill",
                "batch": batch_id,
                "at": step,
                "waited_for_previous_counters_ms": round(waited * 1000, 1),
            },
        )
        kill_marked(self.run)
        raise AssertionError("unreachable: this process has just been killed")

    def _wait_for_counters(self, batch_id: int) -> float:
        start = time.monotonic()
        with psycopg.connect(self.conninfo, autocommit=True) as conn:
            while time.monotonic() - start < COUNTERS_WAIT_S:
                row = conn.execute(
                    "SELECT 1 FROM ops.stream_progress"
                    " WHERE query = %s AND batch_id = %s AND input_rows IS NOT NULL",
                    (QUERY_NAME, batch_id),
                ).fetchone()
                if row is not None:
                    return time.monotonic() - start
                time.sleep(0.002)
        raise TimeoutError(f"batch {batch_id}'s counters never arrived")


class TracedProgress(ProgressLogger):
    """The job's listener, with the tracer called before each batch's counters are written."""

    def __init__(self, conninfo: str, tracer: Tracer) -> None:
        super().__init__(conninfo)
        self._tracer = tracer

    @override
    def onQueryProgress(self, event: QueryProgressEvent) -> None:
        if event.progress.numInputRows:
            self._tracer("counters_due", event.progress.batchId)
        super().onQueryProgress(event)


def main(argv: list[str]) -> int:
    from tributary.config import Settings
    from tributary.logging import configure_logging

    configure_logging("json", "INFO")
    settings = Settings()
    tracer = Tracer(Spec.loads(argv[0]), settings.pg_conninfo, os.environ[RUN_ENV])
    spark = build_session(settings)
    try:
        spark.streams.addListener(TracedProgress(settings.pg_conninfo, tracer))
        start_warehouse_query(
            spark, settings, available_now=True, on_step=tracer
        ).awaitTermination()
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    # Under -m this module is __main__, which the Spark workers cannot import: hand
    # over to the importable copy, so the tracer pickles by reference.
    from bench import crash_job

    sys.exit(crash_job.main(sys.argv[1:]))
