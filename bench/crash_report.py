"""RESULTS.md's M14 tables, rendered from ``bench/results/m14-crash/`` (``make bench-results``)."""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

# Not imported from bench.crash, which needs pyspark: rendering the tables must not.
RESULTS = Path(__file__).resolve().parent / "results" / "m14-crash"
KILLS = (
    "offsets-logged",
    "partition-1",
    "partition-2",
    "partitions-committed",
    "progress-recorded",
    "spark-committed",
)
LATE = ("late-control", "late-before", "late-after")


def _read(name: str, results: Path) -> dict[str, Any]:
    doc: dict[str, Any] = json.loads((results / f"{name}.json").read_text())
    return doc


def _row(*cells: object) -> str:
    text = (f"{c:,}" if isinstance(c, int) and not isinstance(c, bool) else str(c) for c in cells)
    return f"| {' | '.join(text)} |"


def _batches(ids: list[int]) -> str:
    return ", ".join(map(str, ids)) or "none"


def points_table(results: Path = RESULTS) -> str:
    """Per kill point: the state it left, and what the restart made of it."""
    predicted = _read("prediction", results)["points"]
    lines = [
        "| Point | State when killed | Checkpoint after the kill: offsets / commits "
        "| Batch 4's rows already in the table | Batches replayed "
        "| Rows the key absorbed: predicted / measured | Expected | Landed "
        "| Missing: predicted / measured | Batches left without counters |",
        "|--:|:--|:--|--:|:--|:--|--:|--:|:--|:--|",
    ]
    for name in KILLS:
        doc = _read(name, results)
        kill, result = doc["after_kill"], doc["result"]
        batch = doc["batch"]
        written = sum(
            int(e["inserted"])
            for e in doc["events"]
            if e["event"] == "partition_committed" and (e["attempt"], e["batch"]) == (1, batch)
        )
        lines.append(
            _row(
                doc["point"],
                doc["state"],
                f"{kill['offsets']} / {kill['commits']}",
                written,
                _batches(result["replayed"]),
                f"{predicted[name]['absorbed']:,} / {result['absorbed']:,}",
                result["expected"],
                result["landed"],
                f"{predicted[name]['missing']} / {result['missing']}",
                _batches(result["batches_without_counters"]),
            )
        )
    return "\n".join(lines)


def late_table(results: Path = RESULTS) -> str:
    """The three runs with one late event: what the check said, and what the DAG's path did."""
    docs = [_read(name, results) for name in LATE]
    checks = [d["check"] for d in docs]

    def line(label: str, cells: list[object]) -> str:
        return _row(label, *cells)

    def after(check: Mapping[str, Any], done: object) -> object:
        return done if check["passes_planned"] else "no pass"

    return "\n".join(
        [
            "| One event 15 minutes late in batch 4 | No kill | Killed at point 5, before the fix "
            "| Killed at point 5, after the fix |",
            "|:--|:--|:--|:--|",
            line("Events expected / landed", [_landed(d) for d in docs]),
            line(
                "Late event in the table",
                ["no" if c["late_event_missing"] else "yes" for c in checks],
            ),
            line(
                "Batches without counters",
                [_batches(d["result"]["batches_without_counters"]) for d in docs],
            ),
            line("Dropped rows reported", [c["check"]["dropped_by_watermark"] for c in checks]),
            line(
                "Recording gaps reported (records)",
                [
                    f"{c['check']['recording_gaps']} ({c['check']['recording_gap_records']:,})"
                    if "recording_gaps" in c["check"]
                    else "not checked"
                    for c in checks
                ],
            ),
            line("`stream_loss_warehouse`", [c["check"]["status"] for c in checks]),
            line("Passes the DAG plans", [c["passes_planned"] for c in checks]),
            line(
                "Records the pass read / events it wrote back",
                [
                    after(
                        c,
                        f"{c['pass']['records']:,} / {c['pass']['recovered']}"
                        if "pass" in c
                        else "",
                    )
                    for c in checks
                ],
            ),
            line(
                "Events missing at the end",
                [
                    c.get("missing_after_pass", d["result"]["missing"])
                    for c, d in zip(checks, docs, strict=True)
                ],
            ),
            line(
                "`stream_loss_warehouse` at the end",
                [c.get("check_after_pass", c["check"])["status"] for c in checks],
            ),
        ]
    )


def _landed(doc: Mapping[str, Any]) -> str:
    return f"{doc['result']['expected']:,} / {doc['result']['landed']:,}"


def window_table(results: Path = RESULTS) -> str:
    """The point-5 window over the control run's batches."""
    w = _read("control", results)["counter_windows"]
    return "\n".join(
        [
            "| Batches | Median | Maximum | Next batch's offsets logged before the counters |",
            "|--:|--:|--:|--:|",
            _row(
                w["batches"],
                f"{w['median_ms']:.0f} ms",
                f"{w['max_ms']:.0f} ms",
                f"{w['next_offsets_logged_first']} of {w['batches_with_a_next_one']}",
            ),
        ]
    )


def render() -> dict[str, str]:
    if not RESULTS.exists():
        return {}
    return {
        "crash": points_table(),
        "crash-late": late_table(),
        "crash-window": window_table(),
    }
