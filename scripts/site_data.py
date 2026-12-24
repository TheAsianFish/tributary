"""Build the showcase site's data (``site/src/data/*.json``) from committed results.

    uv run python -m scripts.site_data [--check]

The site invents nothing: every file it bundles is a selection from raw
output already in the repository, and this script is the only thing that
writes them.

- ``crash.json``: the traces of ``make bench-crash`` (M14) with the totals
  each run recorded, the prediction committed before the first kill, and the
  totals of M5's fault runs. The page adds the traces up itself; the recorded
  totals are there to compare with.
- ``agent.json``: the 40 warehouse questions with the SQL of both prompt
  passes and the rows PostgreSQL returned (from the recorded executions),
  whether the passes agreed, and the reference numbers shown beside them.

Before writing, the agreement and correctness flags are recomputed from the
rows being published, so a flag the reader can see to be wrong never ships.
``--check`` fails if the committed files are stale; a unit test runs it.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from bench import crash
from eval import agree
from eval.bird.recorded import execution_key, from_record, load_executions
from eval.bird.run import wilson
from eval.bird.score import execution_match
from eval.warehouse_eval import DATABASE, EXECUTIONS, load_questions, same_result
from tributary.agent.execute import QueryResult
from tributary.agent.guard import Guard
from tributary.config import REPO_ROOT

OUT = REPO_ROOT / "site" / "src" / "data"
M5 = REPO_ROOT / "bench" / "results" / "m5-bench"
RUNS = (
    "offsets-logged",
    "partition-1",
    "partition-2",
    "partitions-committed",
    "progress-recorded",
    "spark-committed",
    "late-before",
    "late-after",
)
TRACE_FIELDS = ("batch", "partition", "rows", "inserted", "input_rows", "dropped_by_watermark")

# Published by others and read by hand: not measured in this repository.
SPARK_GUARANTEE = {
    "quote": "By default, foreachBatch provides only at-least-once write guarantees.",
    "source": "https://spark.apache.org/docs/4.1.3/streaming/"
    "apis-on-dataframes-and-datasets.html#foreachbatch",
    "read": "2026-12-24",
}
BIRD_BASELINE = {
    "system": "gpt-4-turbo",
    "questions": 500,
    "percent": 36.0,
    "source": "https://github.com/bird-bench/mini_dev#baseline-performance-on-mini-dev-dataset",
    "read": "2026-12-24",
}
# The best PostgreSQL row BIRD publishes today, on its 2026 revision of the questions.
BIRD_CURRENT = {
    "system": "GPT-6.1 Sol",
    "questions": 500,
    "percent": 89.0,
    "source": "https://huggingface.co/datasets/birdsql/bird_mini_dev#baseline-results",
    "read": "2026-12-24",
}


class InconsistentData(Exception):  # noqa: N818 (reads as the condition it reports)
    """A published flag does not follow from the rows published beside it."""


def _read(path: Path) -> dict[str, Any]:
    document: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    return document


# ---------------------------------------------------------------- the kill test


def trace_event(event: Mapping[str, Any], start: datetime) -> dict[str, Any]:
    """One trace line: milliseconds since the run began, and the fields the page reads."""
    ms = (datetime.fromisoformat(event["t"]) - start).total_seconds() * 1000
    out = {"ms": round(ms), "attempt": event["attempt"], "event": event["event"]}
    out.update({name: event[name] for name in TRACE_FIELDS if name in event})
    if "end_offsets" in event:  # one number per partition: how far into the topic this batch reads
        out["end_offsets"] = [event["end_offsets"][p] for p in sorted(event["end_offsets"])]
    return out


def aftermath(check: Mapping[str, Any]) -> list[dict[str, Any]]:
    """What the platform did about the late event once the job had finished, in order."""

    def checked(result: Mapping[str, Any]) -> dict[str, Any]:
        return {
            "event": "check",
            "status": result["status"],
            "dropped": result["dropped_by_watermark"],
            "gaps": result.get("recording_gaps"),  # None: the check did not look for gaps yet
            "gap_records": result.get("recording_gap_records"),
        }

    steps = [checked(check["check"]), {"event": "plan", "passes": check["passes_planned"]}]
    if "pass" in check:
        done = check["pass"]
        steps.append({"event": "pass", "records": done["records"], "recovered": done["recovered"]})
        steps.append(checked(check["check_after_pass"]))
    return steps


def crash_run(name: str, predicted: Mapping[str, Any]) -> dict[str, Any]:
    doc = crash.read(name)
    start = datetime.fromisoformat(doc["events"][0]["t"])
    result, check = doc["result"], doc.get("check")
    return {
        "id": name,
        "point": doc["point"],
        "state": doc["state"],
        "batch": doc["batch"],
        "started_at": doc["events"][0]["t"],
        "commit": doc["code"]["commit"],
        "file": f"bench/results/m14-crash/{name}.json",
        "late_event": doc["topic"]["late_event"],
        "predicted_absorbed": predicted["points"].get(name, {}).get("absorbed"),
        "recorded": {
            "expected": result["expected"],
            "landed": result["landed"],
            "absorbed": result["absorbed"],
            "missing": result["missing"],
            "missing_at_the_end": (check or {}).get("missing_after_pass", result["missing"]),
            "without_counters": result["batches_without_counters"],
            "offsets_after_kill": doc["after_kill"]["offsets"],
            "commits_after_kill": doc["after_kill"]["commits"],
        },
        "events": [trace_event(e, start) for e in doc["events"]],
        "aftermath": aftermath(check) if check else [],
    }


def fault_runs() -> dict[str, Any]:
    """M5's totals: the whole job or the broker killed at 20, 50 and 80% of a run."""
    docs = [_read(p) for p in sorted(M5.glob("fault-*-rep*.json"))]
    kills = [f for d in docs for f in d["faults"]]
    return {
        "command": "make bench",
        "date": f"{datetime.fromtimestamp(min(f['killed_at'] for f in kills), UTC):%Y-%m-%d}",
        "runs": len(docs),
        "kills": len(kills),
        "events": sum(d["produced"]["delivered"] for d in docs),
        "missing": sum(d[s]["missing"] for d in docs for s in ("postgres", "iceberg")),
        "duplicates": sum(d[s]["duplicates"] for d in docs for s in ("postgres", "iceberg")),
    }


def crash_data() -> dict[str, Any]:
    predicted = crash.read("prediction")
    return {
        "command": "make bench-crash",
        "partitions": len(predicted["partition_rows"]),
        "predicted_at": predicted["made_at"],
        "runs": [crash_run(name, predicted) for name in RUNS],
        "faults": fault_runs(),
        "spark": SPARK_GUARANTEE,
    }


# ------------------------------------------------------------------- the agent


def _cell(value: object) -> str | None:
    return None if value is None else str(value)


def _table(result: QueryResult) -> dict[str, Any]:
    return {
        "columns": list(result.columns),
        "rows": [[_cell(v) for v in row] for row in result.rows],
    }


def _split(table: Mapping[str, Any]) -> dict[str, Any]:
    names = ("agreed_right", "agreed_wrong", "differed_right", "differed_wrong", "p_one_sided")
    return {name: table[name] for name in names}


def questions(summary: Mapping[str, Any]) -> list[dict[str, Any]]:
    executions = load_executions(EXECUTIONS)
    guard = Guard.for_catalog(agree.load_catalog(), max_rows=agree.PLAIN.limits.row_cap)
    reports = {
        run.name: {v["id"]: v for v in _read(run.report)["verdicts"]}
        for run in (agree.PLAIN, agree.SECOND)
    }
    flags = {q["id"]: q for q in summary["questions"]}

    def rows_of(sql: str) -> QueryResult:
        return from_record(executions[execution_key(DATABASE, sql)])

    out = []
    for q in load_questions():
        gold = rows_of(guard.enforce(q.sql).sql)
        answers: dict[str, QueryResult | None] = {}
        passes: dict[str, Any] = {}
        for name, verdicts in reports.items():
            v = verdicts[q.id]
            result = rows_of(v["sql"]) if v["status"] == "answered" else None
            answers[name] = result
            if v["correct"] != (result is not None and same_result(result.rows, gold.rows)):
                raise InconsistentData(f"{q.id}: the {name} pass's verdict and its rows disagree")
            passes[name] = {
                "status": v["status"],
                "right": v["correct"],
                "attempts": v["attempts"],
                "sql": v["sql"],
                "error": v["error"],
                "result": _table(result) if result else None,
            }
        plain, second = answers["plain"], answers["second"]
        same = bool(plain and second and execution_match(plain.rows, second.rows))
        if same != flags[q.id]["agreed"]:
            raise InconsistentData(f"{q.id}: the agreement flag and the rows disagree")
        out.append(
            {
                "id": q.id,
                "question": q.question,
                "difficulty": q.difficulty,
                "agreed": same,
                **passes,
                "gold": {"sql": q.sql.strip(), "result": _table(gold)},
            }
        )
    return out


def one_call() -> dict[str, Any]:
    """The like-for-like row beside BIRD's table: the full schema, one call, no repair."""
    runs = [
        agree.bird_report(s)["variants"]["full"][agree.BIRD_TRACK]["r0"] for s in agree.BIRD_SUBSETS
    ]
    right, total = sum(r["correct"] for r in runs), sum(r["total"] for r in runs)
    low, high = wilson(right, total)
    return {"right": right, "total": total, "low": low, "high": high}


def agent_data() -> dict[str, Any]:
    summary = _read(agree.OUT)
    return {
        "command": "make eval-agree",
        "model": _read(agree.PLAIN.report)["model"],
        # The day the plain pass's report was committed, and the day the second pass ran.
        "recorded": {"plain": "2026-11-09", "second": "2026-11-14"},
        "warehouse": _split(summary["warehouse"]["table"]),
        "bird": _split(summary["bird"]["pooled"]["graded_on"][agree.BIRD_PAIR[0]]),
        "one_call": one_call(),
        "baseline": BIRD_BASELINE,
        "current": BIRD_CURRENT,
        "questions": questions(summary["warehouse"]),
    }


# ----------------------------------------------------------------- the command


def render() -> dict[Path, str]:
    documents = {"crash": crash_data(), "agent": agent_data()}
    return {
        OUT / f"{name}.json": json.dumps(doc, ensure_ascii=False, separators=(",", ":")) + "\n"
        for name, doc in documents.items()
    }


def stale() -> list[str]:
    """The committed files that differ from what the results say."""
    return [
        path.name
        for path, text in render().items()
        if not path.exists() or path.read_text(encoding="utf-8") != text
    ]


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--check", action="store_true", help="fail if a committed file is stale")
    args = parser.parse_args(argv)
    if args.check:
        if names := stale():
            print(f"stale: {', '.join(names)}; run `make site-data`", file=sys.stderr)
            return 1
        return 0
    OUT.mkdir(parents=True, exist_ok=True)
    for path, text in render().items():
        path.write_text(text, encoding="utf-8")
        print(f"{path.relative_to(REPO_ROOT)}: {len(text.encode()) / 1024:.0f} KB")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
