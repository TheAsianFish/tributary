"""``make bench-crash``: the warehouse batch killed between each pair of the job's own writes.

A micro-batch of the ``warehouse`` query is five kinds of write in a fixed order: Spark logs
its offsets (``offsets/N``), the sink commits each partition's transaction, the sink
writes the batch's row in ``ops.stream_progress``, Spark writes ``commits/N``, and the
progress listener adds the batch's loss counters and offsets to that row. ``make bench``
(M5) aimed SIGKILL at two of the gaps by polling; here the job stops itself in each
one (:data:`POINTS`), through a hook the benchmark passes to the sink
(:class:`bench.crash_job.Tracer`), so every state is reached every time.

The committed sample is loaded into a fresh topic first and drained with
``availableNow`` in batches of :data:`CAP` offsets, so batch :data:`BATCH` holds the
same records in every run. Each run has its own database and checkpoint. The job
runs on the host, is killed (every process of it) at its point, and is started again
on the same checkpoint. What is counted: events expected, landed and missing, and
the rows the primary key absorbed when the batch was replayed.

``control`` runs with no kill and records the batch's partition sizes; ``predict``
writes ``prediction.json`` from them and was committed before the first kill; ``run``
makes the kills. The topic of the ``late`` runs holds one more event, stamped 15
minutes behind the watermark, in the killed batch: the watermark drops it, and only
the batch's loss counters say so. After those runs the ``stream_loss`` check and the
DAG's plan (``plan_pass``, ``uncovered``) are read, and a planned pass is run with
``tributary stream reconcile --start uncovered``, the DAG task's own pass. Arm
``before`` reads them without M14's recording gaps, as the platform did until then.

Needs ``docker compose up -d postgres kafka`` and Java 17 on the host. Raw output
(one trace per run) under ``bench/results/m14-crash/``.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import shutil
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from collections.abc import Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import AbstractContextManager, nullcontext
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import patch

import psycopg
from psycopg import sql

from bench.crash_job import RUN_ENV, Kill, Spec, kill_marked, marked_processes, read_trace
from tributary.config import DEFAULT_SAMPLE, REPO_ROOT, Settings
from tributary.events import Event, event_id, event_time
from tributary.ingest.sample import read_sample

RESULTS = Path(__file__).resolve().parent / "results" / "m14-crash"
SCHEMA = 1
"""The trace files' layout; bumped when a field changes meaning."""

CAP = 5_000
"""``maxOffsetsPerTrigger``: eleven batches of the 50,000-event sample, each a record
or two under the cap (Spark rounds each partition's share down)."""
BATCH = 4
"""The batch every kill is aimed at: batches before it to compare with, and after it."""
PARTITIONS = 3
DELAY_S = 600
LATE_BEHIND_S = DELAY_S + 900
"""15 minutes behind the watermark, which trails the newest event by 10."""
LATE_AT = BATCH * CAP + CAP // 2
LATE_ID = "00000000-0000-4000-8000-000000000014"
ATTEMPT_TIMEOUT_S = 300.0
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3"


@dataclass(frozen=True, slots=True)
class Point:
    """One state between two writes: its number in PLAN.md, and how the job is stopped there."""

    name: str
    number: int | None
    state: str
    kill: Kill | None
    late: bool = False
    arm: str = "after"
    """``before``: the check and the plan read without recording gaps (until M14)."""

    @property
    def master(self) -> str:
        """One core where partitions must commit one after another."""
        in_order = self.kill is not None and self.kill.step == "partition_committed"
        return "local[1]" if in_order else f"local[{PARTITIONS}]"


POINTS = (
    Point("control", None, "no kill", None),
    Point("late-control", None, "no kill, one late event", None, late=True),
    Point("offsets-logged", 1, "offsets logged, nothing written", Kill("batch_started", BATCH)),
    Point("partition-1", 2, "partition 1 of 3 committed", Kill("partition_committed", BATCH, 1)),
    Point("partition-2", 2, "partition 2 of 3 committed", Kill("partition_committed", BATCH, 2)),
    Point(
        "partitions-committed",
        3,
        "every partition committed, no sink row",
        Kill("partitions_committed", BATCH),
    ),
    Point(
        "progress-recorded",
        4,
        "sink row written, Spark's commit not",
        Kill("progress_recorded", BATCH),
    ),
    Point(
        "spark-committed",
        5,
        "Spark's commit written, the counters not",
        Kill("counters_due", BATCH),
    ),
    Point(
        "late-before",
        5,
        "the same, one late event in the batch, before the fix",
        Kill("counters_due", BATCH),
        late=True,
        arm="before",
    ),
    Point(
        "late-after",
        5,
        "the same, one late event in the batch, after the fix",
        Kill("counters_due", BATCH),
        late=True,
    ),
)
BY_NAME = {p.name: p for p in POINTS}


def log(event: str, **fields: Any) -> None:
    now = datetime.now(UTC).isoformat(timespec="seconds")
    print(json.dumps({"t": now, "event": event, **fields}, default=str), flush=True)


# ---------------------------------------------------------------- the topic


def crash_events(sample: Path = DEFAULT_SAMPLE, *, late: bool = False) -> list[Event]:
    """The sample in stream order; with ``late``, one more event in the killed batch."""
    events = list(read_sample(sample))
    if late:
        newest = max(event_time(e) for e in events[:LATE_AT])
        model = events[LATE_AT]
        stamped = int(newest.timestamp()) - LATE_BEHIND_S
        events.insert(
            LATE_AT,
            {**model, "meta": {**model["meta"], "id": LATE_ID}, "timestamp": stamped},
        )
    return events


def topic_name(late: bool) -> str:
    return "bench.crash.late" if late else "bench.crash.sample"


def records_held(bootstrap: str, topic: str) -> int:
    """The records in the topic, or -1 if retention has deleted any of them."""
    from confluent_kafka import Consumer, KafkaException, TopicPartition

    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "bench-crash"})
    try:
        for attempt in range(5):  # librdkafka can drop a fresh handle's first request
            try:
                marks = [
                    consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
                    for p in range(PARTITIONS)
                ]
            except KafkaException:
                time.sleep(0.5 * (attempt + 1))
                continue
            return sum(high for _low, high in marks) if not any(low for low, _ in marks) else -1
        raise RuntimeError(f"no offsets for {topic} from {bootstrap}")
    finally:
        consumer.close()


def load_topic(settings: Settings, *, late: bool, fresh: bool) -> int:
    """The topic holding :func:`crash_events`, created and filled unless it already is
    (``fresh`` recreates it); the records in it."""
    from confluent_kafka.admin import AdminClient

    from tributary.ingest.producer import ensure_topic, make_producer, produce_events

    topic, events = topic_name(late), crash_events(late=late)
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
    if topic in admin.list_topics(timeout=10).topics:
        held = records_held(settings.kafka_bootstrap, topic)
        if held == len(events) and not fresh:
            return held
        admin.delete_topics([topic])[topic].result(timeout=30)
        while topic in admin.list_topics(timeout=10).topics:
            time.sleep(0.2)
    ensure_topic(settings.kafka_bootstrap, topic, PARTITIONS)
    stats = produce_events(events, make_producer(settings.kafka_bootstrap), topic)
    if stats.delivered != len(events):
        raise RuntimeError(f"{stats.delivered} of {len(events)} events reached {topic}")
    log("topic_loaded", topic=topic, records=stats.delivered)
    return stats.delivered


# ----------------------------------------------------- the database and the checkpoint


def fresh_database(settings: Settings, name: str) -> Settings:
    """An empty database of this run's own, with the landing table and ``ops``."""
    from tributary.stream.sink import ensure_schema

    drop_database(settings, name)
    with psycopg.connect(settings.pg_conninfo, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    mine = settings.model_copy(update={"pg_database": name})
    ensure_schema(mine.pg_conninfo)
    ensure_schema(mine.pg_conninfo, "ops.sql")
    return mine


def drop_database(settings: Settings, name: str) -> None:
    with psycopg.connect(settings.pg_conninfo, autocommit=True) as conn:
        conn.execute(
            sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name))
        )


def log_files(checkpoint: Path, name: str) -> dict[int, Path]:
    """Batch id to file in the checkpoint's ``offsets`` or ``commits`` log."""
    folder = checkpoint / name
    if not folder.is_dir():
        return {}
    return {int(p.name): p for p in folder.iterdir() if p.name.isdigit()}


def end_offsets(text: str) -> dict[str, int]:
    """The end offsets of one ``offsets/N`` file: a version line, the batch's metadata,
    then one JSON line per source."""
    [offsets] = json.loads(text.splitlines()[2]).values()
    return {str(p): int(o) for p, o in sorted(offsets.items())}


def checkpoint_events(checkpoint: Path, attempt: int, seen: set[Path]) -> list[dict[str, Any]]:
    """``offsets_logged`` and ``spark_committed`` for every log file not in ``seen`` (which
    is updated). The time is the file's mtime: when Spark wrote it, just before the
    rename that publishes it."""
    out: list[dict[str, Any]] = []
    for name, event in (("offsets", "offsets_logged"), ("commits", "spark_committed")):
        for batch, path in log_files(checkpoint, name).items():
            if path in seen:
                continue
            seen.add(path)
            record = {
                "t": path.stat().st_mtime_ns / 1e9,
                "attempt": attempt,
                "event": event,
                "batch": batch,
            }
            if name == "offsets":
                record["end_offsets"] = end_offsets(path.read_text())
            out.append(record)
    return out


COUNTERS_SQL = (
    "SELECT batch_id, reported_at, input_rows, dropped_by_watermark FROM ops.stream_progress"
    " WHERE query = 'warehouse' AND input_rows IS NOT NULL ORDER BY batch_id"
)


def counters_events(
    conninfo: str, attempt: int, seen: set[tuple[int, float]]
) -> list[dict[str, Any]]:
    """``counters_recorded`` for every report not in ``seen`` (updated), at ``reported_at``
    (PostgreSQL's clock; the container shares the host's)."""
    out: list[dict[str, Any]] = []
    with psycopg.connect(conninfo) as conn:
        for batch, reported, rows, dropped in conn.execute(COUNTERS_SQL).fetchall():
            key = (int(batch), reported.timestamp())
            if key in seen:
                continue
            seen.add(key)
            out.append(
                {
                    "t": key[1],
                    "attempt": attempt,
                    "event": "counters_recorded",
                    "batch": key[0],
                    "input_rows": int(rows),
                    "dropped_by_watermark": int(dropped),
                }
            )
    return out


def sink_state(conninfo: str) -> dict[str, Any]:
    """What PostgreSQL holds: rows landed, batches with a sink row, batches with counters."""
    with psycopg.connect(conninfo) as conn:
        landed = conn.execute("SELECT count(*) FROM raw.recentchange").fetchone()
        rows = conn.execute(
            "SELECT batch_id, rows > 0, input_rows IS NOT NULL FROM ops.stream_progress"
            " WHERE query = 'warehouse' ORDER BY batch_id"
        ).fetchall()
    assert landed is not None
    return {
        "landed": int(landed[0]),
        "sink_rows": [int(b) for b, sink, _ in rows if sink],
        "counters": [int(b) for b, _, counters in rows if counters],
    }


def absent_ids(conninfo: str, ids: Iterable[str]) -> list[str]:
    """The ids of ``ids`` that are not in ``raw.recentchange``."""
    with psycopg.connect(conninfo) as conn:
        landed = {str(r[0]) for r in conn.execute("SELECT event_id FROM raw.recentchange")}
    return sorted(set(ids) - landed)


# ------------------------------------------------------------------- one run


def attempt_env(settings: Settings, point: Point, checkpoint: Path, run: str) -> dict[str, str]:
    """The job's configuration, as any deployment would give it, plus the run's marker."""
    return {
        **os.environ,
        RUN_ENV: run,
        "PYTHONPATH": str(REPO_ROOT),
        "PYSPARK_PYTHON": sys.executable,
        "TRIBUTARY_PG_DATABASE": settings.pg_database,
        "TRIBUTARY_TOPIC": topic_name(point.late),
        "TRIBUTARY_TOPIC_PARTITIONS": str(PARTITIONS),
        "TRIBUTARY_CHECKPOINT_DIR": str(checkpoint),
        "TRIBUTARY_WATERMARK_DELAY": f"{DELAY_S} seconds",
        "TRIBUTARY_MAX_OFFSETS_PER_TRIGGER": str(CAP),
        "TRIBUTARY_STREAM_SINK": "postgres",
        "TRIBUTARY_SPARK_MASTER": point.master,
        "TRIBUTARY_SPARK_PACKAGES": KAFKA_PACKAGE,
        "TRIBUTARY_LAKE_ENABLED": "false",
    }


def run_attempt(spec: Spec, env: dict[str, str], logfile: Path) -> dict[str, Any]:
    """Run the job once; it must drain the topic, or die by SIGKILL if ``spec`` has a kill."""
    started = time.time()
    with logfile.open("ab") as out:
        proc = subprocess.Popen(
            [sys.executable, "-m", "bench.crash_job", spec.dumps()],
            env=env,
            cwd=REPO_ROOT,
            stdout=out,
            stderr=out,
            start_new_session=True,
        )
        try:
            code = proc.wait(timeout=ATTEMPT_TIMEOUT_S)
        finally:
            kill_marked(env[RUN_ENV])  # nothing of the attempt outlives it, on any path
    while marked_processes(env[RUN_ENV]):
        time.sleep(0.01)
    if code != (-9 if spec.kill else 0):
        tail = "\n".join(logfile.read_text(errors="replace").splitlines()[-30:])
        raise RuntimeError(f"attempt {spec.attempt} exited with {code}:\n{tail}")
    return {"attempt": spec.attempt, "exit": code, "started": started, "ended": time.time()}


def run_point(settings: Settings, point: Point) -> dict[str, Any]:
    """One run, start to finish, as the document written to ``bench/results/m14-crash/``."""
    ids = [event_id(e) for e in crash_events(late=point.late)]
    name = "tributary_crash_" + point.name.replace("-", "_")
    mine = fresh_database(settings, name)
    work = Path(tempfile.mkdtemp(prefix=f"tributary-crash-{point.name}-"))
    checkpoint, trace, logfile = work / "checkpoint", work / "trace.jsonl", work / "job.log"
    env = attempt_env(mine, point, checkpoint, uuid.uuid4().hex)
    seen_files: set[Path] = set()
    seen_reports: set[tuple[int, float]] = set()
    events: list[dict[str, Any]] = []
    attempts: list[dict[str, Any]] = []
    after_kill: dict[str, Any] | None = None

    def attempt(number: int, kill: Kill | None) -> None:
        done = run_attempt(Spec(str(trace), number, kill), env, logfile)
        attempts.append(done)
        events.append({"t": done["started"], "attempt": number, "event": "start"})
        events.append({"t": done["ended"], "attempt": number, "event": "exit"})
        events.extend(checkpoint_events(checkpoint, number, seen_files))
        events.extend(counters_events(mine.pg_conninfo, number, seen_reports))

    try:
        attempt(1, point.kill)
        if point.kill is not None:
            after_kill = {
                "offsets": max(log_files(checkpoint, "offsets"), default=None),
                "commits": max(log_files(checkpoint, "commits"), default=None),
                **sink_state(mine.pg_conninfo),
            }
            attempt(2, None)
        events.extend(read_trace(trace))
        events.sort(key=lambda e: float(e["t"]))
        missing = absent_ids(mine.pg_conninfo, ids)
        doc: dict[str, Any] = {
            "schema": SCHEMA,
            "run": point.name,
            "point": point.number,
            "state": point.state,
            "batch": BATCH if point.kill else None,
            "topic": {"records": len(ids), "partitions": PARTITIONS, "late_event": point.late},
            "max_offsets_per_trigger": CAP,
            "master": point.master,
            "code": code_version(),
            "attempts": [{"attempt": a["attempt"], "exit": a["exit"]} for a in attempts],
            "after_kill": after_kill,
            "result": {
                "expected": len(set(ids)),
                "landed": sink_state(mine.pg_conninfo)["landed"],
                "missing": len(missing),
                "missing_ids": missing[:5],
                **replay_counts(events),
                "batches_without_counters": without_counters(events),
            },
        }
        if point.late:
            doc["check"] = judge_late(mine, point, env, ids)
        doc["events"] = [{**e, "t": iso(float(e["t"]))} for e in events]
    except BaseException:
        log("run_failed", run=point.name, kept=str(work), database=name)
        raise
    shutil.rmtree(work)
    drop_database(settings, name)
    return doc


def iso(t: float) -> str:
    return datetime.fromtimestamp(t, UTC).isoformat(timespec="microseconds")


def code_version() -> dict[str, Any]:
    def git(*args: str) -> str:
        done = subprocess.run(["git", *args], cwd=REPO_ROOT, capture_output=True, text=True)
        return done.stdout.strip()

    return {
        "commit": git("rev-parse", "--short", "HEAD"),
        "tributary_dirty": bool(git("status", "--porcelain", "--", "tributary")),
    }


# -------------------------------------------------- what a trace says (pure functions)


def replay_counts(events: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """The batches the restart ran again, and the rows the primary key absorbed in each
    (offered to the sink on the second attempt and not inserted)."""
    first = {e["batch"] for e in events if e["event"] == "batch_started" and e["attempt"] == 1}
    second = {e["batch"] for e in events if e["event"] == "batch_started" and e["attempt"] == 2}
    replayed = sorted(first & second)
    absorbed = {
        str(b): sum(
            int(e["rows"]) - int(e["inserted"])
            for e in events
            if e["event"] == "partition_committed" and e["attempt"] == 2 and e["batch"] == b
        )
        for b in replayed
    }
    return {
        "replayed": replayed,
        "absorbed": sum(absorbed.values()),
        "absorbed_by_batch": absorbed,
    }


def without_counters(events: Sequence[Mapping[str, Any]]) -> list[int]:
    """Batches Spark committed whose loss counters were never recorded."""
    committed = {int(e["batch"]) for e in events if e["event"] == "spark_committed"}
    recorded = {int(e["batch"]) for e in events if e["event"] == "counters_recorded"}
    read = {int(e["batch"]) for e in events if e["event"] == "partition_committed"}
    return sorted((committed & read) - recorded)


def partition_rows(events: Sequence[Mapping[str, Any]], batch: int) -> dict[str, int]:
    """Rows each partition of ``batch`` committed on the first attempt, by partition id."""
    return {
        str(e["partition"]): int(e["rows"])
        for e in sorted(events, key=lambda e: int(e.get("partition") or 0))
        if (e["event"], e.get("batch"), e["attempt"]) == ("partition_committed", batch, 1)
    }


def counter_windows(events: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """How long each batch was committed with no counters: the point-5 window, in ms, and
    how many batches had the next one's offsets logged before their counters arrived."""

    def times(name: str) -> dict[int, float]:
        return {
            int(e["batch"]): datetime.fromisoformat(str(e["t"])).timestamp()
            for e in events
            if e["event"] == name
        }

    commits, counters, offsets = (
        times("spark_committed"),
        times("counters_recorded"),
        times("offsets_logged"),
    )
    widths = {b: (counters[b] - commits[b]) * 1000 for b in sorted(commits.keys() & counters)}
    followed = [b for b in widths if b + 1 in offsets]
    return {
        "batches": len(widths),
        "ms": {str(b): round(w, 1) for b, w in widths.items()},
        "median_ms": round(statistics.median(widths.values()), 1),
        "max_ms": round(max(widths.values()), 1),
        "batches_with_a_next_one": len(followed),
        "next_offsets_logged_first": sum(1 for b in followed if offsets[b + 1] < counters[b]),
    }


# ------------------------------------------------------------- the check and the plan


CHECKING = threading.Lock()
"""Held around every check: ``before`` patches the module for the whole process, and runs
judged on other threads must not read their gaps through its patch."""


def judge_late(
    settings: Settings, point: Point, env: Mapping[str, str], ids: Sequence[str]
) -> dict[str, Any]:
    """What the platform says about the late event, and what the DAG then does: the check,
    the plan of ``reconcile_drops``, its pass if it planned one, and the check again."""
    from tributary.stream.reconcile import plan_pass
    from tributary.warehouse import stream_health
    from tributary.warehouse.stream_health import check_stream, summary

    settings = settings.model_copy(update={"topic": topic_name(late=True)})
    until_m14: AbstractContextManager[object] = (
        patch.object(stream_health, "recording_gaps", lambda *_a: [], create=True)
        if point.arm == "before"
        else nullcontext()
    )
    with CHECKING, until_m14:
        [check] = summary(check_stream(settings, "bench-crash-1", raise_on_fail=False))
        plan = plan_pass(settings, "uncovered")
    out: dict[str, Any] = {
        "arm": point.arm,
        "check": check,
        "passes_planned": 0 if plan is None else 1,
        "plan": None if plan is None else {"begin": plan.begin, "end": plan.committed},
        "late_event_missing": LATE_ID in absent_ids(settings.pg_conninfo, ids),
    }
    if plan is None:
        return out
    done = subprocess.run(
        [
            str(Path(sys.executable).parent / "tributary"),
            *("stream", "reconcile", "--start", "uncovered"),
        ],
        env=dict(env),
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=ATTEMPT_TIMEOUT_S,
    )
    if done.returncode:
        raise RuntimeError(f"the pass failed:\n{done.stderr[-3000:]}")
    [line] = [ln for ln in done.stdout.splitlines() if ln.startswith("{")]
    with CHECKING:
        [again] = summary(check_stream(settings, "bench-crash-2", raise_on_fail=False))
    out["pass"] = json.loads(line)
    out["check_after_pass"] = again
    out["missing_after_pass"] = len(absent_ids(settings.pg_conninfo, ids))
    return out


# ---------------------------------------------------------------- the prediction


def predict(control: Mapping[str, Any]) -> dict[str, Any]:
    """What every kill should show, from the rule and the control run's partition sizes."""
    sizes = partition_rows(control["events"], BATCH)
    rows = list(sizes.values())
    whole = sum(rows)
    absorbed = {
        "offsets-logged": 0,
        "partition-1": rows[0],
        "partition-2": rows[0] + rows[1],
        "partitions-committed": whole,
        "progress-recorded": whole,
        "spark-committed": 0,
    }
    events = int(control["result"]["expected"])
    return {
        "made_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "rule": {
            "absorbed": "the rows of the killed batch already committed when the kill lands: the"
            " restart replays a batch with no commit file whole, from its logged offsets, and the"
            " primary key absorbs what is there. Nothing at point 1, the partitions before the"
            " kill at point 2, the whole batch at points 3 and 4. At point 5 the batch has its"
            " commit file, so it is not replayed.",
            "missing": "0 at every point. At point 5 with a late event in the batch, that event:"
            " the watermark dropped it, and the counters that say so were never written.",
            "partitions": "at point 2 one core runs the partitions in order, so the first k are"
            " partitions 0 to k-1",
        },
        "batch": BATCH,
        "partition_rows": sizes,
        "batch_rows": whole,
        "points": {
            name: {
                "expected": events,
                "landed": events,
                "missing": 0,
                "absorbed": n,
                "replayed": name != "spark-committed",
                "commits_after_kill": BATCH if name == "spark-committed" else BATCH - 1,
            }
            for name, n in absorbed.items()
        },
        "late": {
            "late-control": {"check": "fail", "passes_planned": 1, "missing_after_pass": 0},
            "late-before": {"check": "pass", "passes_planned": 0, "missing": 1},
            "late-after": {
                "check": "fail",
                "passes_planned": 1,
                "missing": 1,
                "missing_after_pass": 0,
            },
        },
        "window_ms": {"median_between": [100, 300]},
    }


# ----------------------------------------------------------------------- the command


def java_major() -> int:
    home = os.environ.get("JAVA_HOME")
    java = str(Path(home) / "bin" / "java") if home else "java"
    text = subprocess.run([java, "-version"], capture_output=True, text=True, check=True).stderr
    return int(text.split('"')[1].split(".")[0])


def write(name: str, doc: Mapping[str, Any], out: Path) -> None:
    """Indented JSON, with each trace event on a line of its own."""
    out.mkdir(parents=True, exist_ok=True)
    body = {k: v for k, v in doc.items() if k != "events"}
    text = json.dumps(body, indent=1, default=str)
    if "events" in doc:
        lines = ",\n  ".join(json.dumps(e) for e in doc["events"])
        text = text.removesuffix("\n}") + f',\n "events": [\n  {lines}\n ]\n}}'
    (out / f"{name}.json").write_text(text + "\n")


def read(name: str, out: Path = RESULTS) -> dict[str, Any]:
    doc: dict[str, Any] = json.loads((out / f"{name}.json").read_text())
    return doc


def run_all(names: Sequence[str], out: Path, jobs: int) -> None:
    """The named runs. The control times its batches, so it runs alone and first; the
    others are counted, not timed, and run ``jobs`` at a time on databases of their own."""
    if java_major() not in (17, 21):
        raise SystemExit("Spark 4.1 needs Java 17 or 21; set JAVA_HOME")
    settings = Settings()
    points = [BY_NAME[n] for n in names]
    if any(p.kill for p in points) and not (out / "prediction.json").exists():
        raise SystemExit("no prediction.json: run `control`, then `predict`, before any kill")

    def one(point: Point) -> None:
        start = time.monotonic()
        doc = run_point(settings, point)
        if point.name == "control":
            doc["counter_windows"] = counter_windows(doc["events"])
            doc["environment"] = {
                "nproc": os.cpu_count(),
                "kernel": platform.release(),
                "java": java_major(),
            }
        write(point.name, doc, out)
        result = {k: v for k, v in doc["result"].items() if k != "missing_ids"}
        log("run_done", run=point.name, seconds=round(time.monotonic() - start, 1), **result)

    for late in sorted({p.late for p in points}):
        load_topic(settings, late=late, fresh=any(p.name == "control" for p in points))
    for point in (p for p in points if p.name == "control"):
        one(point)
    with ThreadPoolExecutor(jobs) as pool:
        for future in [pool.submit(one, p) for p in points if p.name != "control"]:
            future.result()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").partition("\n")[0])
    parser.add_argument("command", choices=["control", "predict", "run"])
    parser.add_argument("--points", default="", help="comma-separated run names (default: all)")
    parser.add_argument("--jobs", type=int, default=2, help="runs at a time (the control is alone)")
    parser.add_argument("--out", type=Path, default=RESULTS)
    args = parser.parse_args(argv)
    if args.command == "predict":
        write("prediction", predict(read("control", args.out)), args.out)
        return 0
    if args.command == "control":
        names = ["control"]
    else:
        names = args.points.split(",") if args.points else [p.name for p in POINTS]
    run_all(names, args.out, args.jobs)
    return 0


if __name__ == "__main__":
    sys.exit(main())
