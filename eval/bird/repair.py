"""M16: does a repair work better when it is told which column exists?

    uv run python -m eval.bird.repair [--check]   # offline: the chains, the rule, the tables
    uv run python -m eval.bird.repair hints       # needs `make bird`: hints and owners
    uv run python -m eval.bird.repair control     # needs Ollama: do recorded replies reproduce?

A **chain** is one distinct prompt under one prompt variant whose first draft
fails on an unknown column (SQLSTATE 42703); it *runs* when it ends in a
statement PostgreSQL executes, within two repairs. The recorded runs hold 45
of them. An **arm** is a setting of what a repair is told: ``""`` as recorded,
``+h`` with PostgreSQL's hint, ``+h+o`` with the owning tables as well
(:mod:`tributary.agent.repair`).

The unit of the test is the question, not the chain, because the same
question under three variants tends to fail for the same reason. A question
improves when more of its chains run than as recorded and worsens when fewer
do; :func:`verdict` reads the exact two-sided sign test over the questions
that changed. The rule was committed in RESULTS.md before any model call.

The default command replays every arm from the recordings and writes
``eval/results/bird-repair.json`` and RESULTS.md's ``repair:*`` tables;
``--check`` fails instead when either would change (CI runs it).
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from functools import partial
from typing import Any

import psycopg

from eval.bird import data
from eval.bird.load import bird_conninfo, load_catalogs
from eval.bird.paired import mcnemar_exact, pair
from eval.bird.recorded import load_executions
from eval.bird.run import (
    EXECUTIONS,
    RECORDINGS,
    RESULTS,
    ROW_CAP,
    TIMEOUT_MS,
    Harness,
    Memo,
    Prediction,
    Variant,
    report_path,
)
from tributary.agent.execute import ExecutionError, PostgresExecutor
from tributary.agent.provider import (
    InvalidOutput,
    ModelRequest,
    ModelResponse,
    Provider,
    RecordingMissing,
)
from tributary.agent.providers.fake import FakeProvider
from tributary.agent.providers.ollama import OllamaProvider
from tributary.agent.repair import UNDEFINED_COLUMN, missing_column, owners
from tributary.config import REPO_ROOT, get_settings
from tributary.logging import configure_logging

MODEL = "qwen2.5-coder:7b"
MODEL_RECORDINGS = RECORDINGS / "bird-qwen2.5-coder-7b.jsonl"
RESULTS_MD = REPO_ROOT / "RESULTS.md"
HINTS = RESULTS / "bird-repair-hints.json"
CONTROL = RESULTS / "bird-repair-control.json"
OUT = RESULTS / "bird-repair.json"

ARMS: tuple[str, ...] = ("+h", "+h+o")
VARIANTS: dict[str, tuple[str, ...]] = {
    "dev50": ("full", "bm25-k4", "full+a", "full+v+f+a"),
    "holdout50": ("full", "full+a", "full+v+f+a"),
}
ALPHA = 0.05
# Six questions all changing the same way give p = 0.031; five give 0.0625.
MIN_CHANGED = 6
CONTROL_CALLS = 10


# --- the rule ---------------------------------------------------------------------------------


def verdict(improved: int, worsened: int) -> str:
    """The rule fixed before the run, for one arm against the recorded repairs."""
    if improved + worsened < MIN_CHANGED:
        return "too few to tell"
    if mcnemar_exact(improved, worsened) < ALPHA:
        return "helps" if improved > worsened else "hurts"
    return "inconclusive"


def choose(changes: Mapping[str, tuple[int, int]]) -> str:
    """The arm to switch on (``""``: none): the helping arm with the larger net gain.

    ``changes`` is (improved, worsened) per arm, the shorter message first, so a tie keeps it.
    """
    best, best_net = "", 0
    for arm, (improved, worsened) in changes.items():
        if verdict(improved, worsened) == "helps" and improved - worsened > best_net:
            best, best_net = arm, improved - worsened
    return best


# --- chains, read from the replay ---------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Chain:
    """One prompt under one variant and arm whose first draft names an unknown column."""

    subset: str
    question: int
    variant: str
    arm: str
    prompt: str
    runs: bool
    attempts: int
    # What the verdict is on each track that asks this prompt (False when it does not run).
    correct: tuple[tuple[str, bool], ...]
    repair_input_tokens: tuple[int, ...]
    # The first repair sent back the statement that had just failed, word for word.
    resent: bool = False


def is_chain(prediction: Prediction) -> bool:
    first = prediction.outcome.attempts[0]
    return first.failure is not None and first.failure.sqlstate == UNDEFINED_COLUMN


def resends(prediction: Prediction) -> bool:
    """Whether the first repair is the failed first draft again, whitespace aside."""
    sqls = [
        " ".join(a.draft.sql.split()) if a.draft else "" for a in prediction.outcome.attempts[:2]
    ]
    return len(sqls) == 2 and sqls[0] != "" and sqls[0] == sqls[1]


def replay_harness(subset: str) -> Harness:
    harness = Harness(
        get_settings(),
        Memo(FakeProvider(MODEL_RECORDINGS)),
        load_catalogs(),
        replay=True,
        example_exclude=frozenset(q.id for q in data.select(data.questions("official"), subset)),
    )
    harness.executions = load_executions(EXECUTIONS)
    return harness


def read_chains(harness: Harness, subset: str, arms: Sequence[str]) -> list[Chain]:
    """Every chain of ``subset`` in each arm, one per distinct prompt and variant."""
    chains = []
    for variant in VARIANTS[subset]:
        for arm in arms:
            found: dict[str, tuple[int, Prediction, dict[str, bool]]] = {}
            for track in data.TRACKS:
                for q in data.select(data.questions(track), subset):
                    prediction, _, _ = harness.predict(q, Variant.parse(variant + arm))
                    if not is_chain(prediction):
                        continue
                    graded = harness.grade(q, Variant.parse(variant + arm))
                    found.setdefault(q.prompt, (q.id, prediction, {}))[2][track] = graded.correct
            for prompt, (qid, prediction, correct) in found.items():
                attempts = prediction.outcome.attempts
                chains.append(
                    Chain(
                        subset=subset,
                        question=qid,
                        variant=variant,
                        arm=arm,
                        prompt=prompt,
                        runs=prediction.outcome.status == "answered",
                        attempts=len(attempts),
                        correct=tuple(sorted(correct.items(), reverse=True)),
                        repair_input_tokens=tuple(a.usage.input_tokens for a in attempts[1:]),
                        resent=resends(prediction),
                    )
                )
    return chains


def _replay(arms: Sequence[str], subset: str) -> list[Chain]:
    configure_logging(get_settings().log_format, "ERROR")  # a spawned worker starts afresh
    return read_chains(replay_harness(subset), subset, arms)


def running(chains: Iterable[Chain], arm: str) -> dict[int, tuple[int, int]]:
    """Per question: (chains that run, chains) in ``arm``."""
    counts: dict[int, list[int]] = {}
    for c in chains:
        if c.arm == arm:
            entry = counts.setdefault(c.question, [0, 0])
            entry[0] += c.runs
            entry[1] += 1
    return {q: (r, n) for q, (r, n) in sorted(counts.items())}


def changed(chains: Sequence[Chain], arm: str) -> tuple[list[int], list[int]]:
    """The questions that improve and the ones that worsen in ``arm``."""
    base, other = running(chains, ""), running(chains, arm)
    if {q: n for q, (_, n) in base.items()} != {q: n for q, (_, n) in other.items()}:
        raise ValueError(f"{arm} has other chains than the recorded run: a first draft changed")
    improved = [q for q in base if other[q][0] > base[q][0]]
    worsened = [q for q in base if other[q][0] < base[q][0]]
    return improved, worsened


def _rescues(chains: Sequence[Chain], arm: str) -> dict[str, Any]:
    """Chains that run only in ``arm`` or only as recorded, and whether the answer is right."""
    base = {(c.variant, c.prompt): c for c in chains if c.arm == ""}
    out: dict[str, Any] = {"rescued": 0, "broken": 0, "graded": {}}
    graded: dict[str, Counter[str]] = {t: Counter() for t in data.TRACKS}
    for c in chains:
        if c.arm != arm:
            continue
        before = base[(c.variant, c.prompt)]
        out["broken"] += before.runs and not c.runs
        if c.runs and not before.runs:
            out["rescued"] += 1
            for track, ok in c.correct:
                graded[track]["right" if ok else "wrong"] += 1
    out["graded"] = {t: {k: n[k] for k in ("right", "wrong")} for t, n in graded.items()}
    return out


def _first_repair_tokens(chains: Sequence[Chain], arm: str) -> dict[str, Any]:
    """Input tokens the arm adds to a chain's first repair: the same request plus the notes."""
    base = {(c.variant, c.prompt): c for c in chains if c.arm == ""}
    added = [
        c.repair_input_tokens[0] - base[(c.variant, c.prompt)].repair_input_tokens[0]
        for c in chains
        if c.arm == arm and c.repair_input_tokens
    ]
    told = [n for n in added if n]
    return {
        "first_repairs": len(added),
        "told_more": len(told),
        "mean_added": round(sum(told) / len(told), 1) if told else 0.0,
        "max_added": max(told, default=0),
    }


def _resent(chains: Sequence[Chain], arm: str) -> dict[str, int]:
    """First repairs that repeat the failed statement, how many of those chains then fail,
    and how many chains that repeated and failed as recorded run in this arm."""
    mine = [c for c in chains if c.arm == arm]
    stuck = {(c.variant, c.prompt) for c in chains if c.arm == "" and c.resent and not c.runs}
    return {
        "resent": sum(c.resent for c in mine),
        "resent_and_failed": sum(c.resent and not c.runs for c in mine),
        "rescued_from_resent": sum(c.runs and (c.variant, c.prompt) in stuck for c in mine),
    }


def analyse(chains: Sequence[Chain], arms: Sequence[str]) -> dict[str, Any]:
    """Everything the tables say about the chains (Any: JSON)."""
    by_question: dict[str, Any] = {}
    counts = {arm: running(chains, arm) for arm in ("", *arms)}
    for q, (_, n) in counts[""].items():
        subset = next(c.subset for c in chains if c.question == q)
        by_question[str(q)] = {
            "subset": subset,
            "chains": n,
            "runs": {arm: counts[arm][q][0] for arm in counts},
        }
    by_variant = {
        variant: {
            "chains": sum(c.variant == variant and c.arm == "" for c in chains),
            "runs": {
                arm: sum(c.variant == variant and c.arm == arm and c.runs for c in chains)
                for arm in counts
            },
        }
        for variant in VARIANTS["dev50"]
    }
    results = {}
    changes = {}
    for arm in arms:
        improved, worsened = changed(chains, arm)
        changes[arm] = (len(improved), len(worsened))
        results[arm] = {
            "improved": improved,
            "worsened": worsened,
            "p": round(mcnemar_exact(len(improved), len(worsened)), 6),
            "verdict": verdict(len(improved), len(worsened)),
            **_rescues(chains, arm),
            "tokens": _first_repair_tokens(chains, arm),
        }
    return {
        "chains": len([c for c in chains if c.arm == ""]),
        "questions": len(by_question),
        "never_run": sum(c.arm == "" and not c.runs for c in chains),
        "questions_never_run": len({c.question for c in chains if c.arm == "" and not c.runs}),
        "by_question": by_question,
        "by_variant": by_variant,
        "arms": results,
        "resent": {arm: _resent(chains, arm) for arm in counts},
        "chosen": choose(changes) if arms else None,
    }


# --- accuracy, from the committed reports -------------------------------------------------------


def _reports(subset: str) -> tuple[dict[str, Any], dict[str, Any]] | None:
    base = report_path("ollama", MODEL, subset)
    arms = report_path("ollama", MODEL, subset, repair=True)
    if not arms.exists():
        return None
    return json.loads(base.read_text("utf-8")), json.loads(arms.read_text("utf-8"))


def accuracy_rows(
    reports: Sequence[tuple[dict[str, Any], dict[str, Any]]], arms: Sequence[str]
) -> list[dict[str, Any]]:
    """Execution accuracy per variant and arm, paired with the recorded run (Any: JSON)."""
    merged = [
        {**base, "variants": {**base["variants"], **repair["variants"]}} for base, repair in reports
    ]
    rows = []
    for variant in VARIANTS["dev50"]:
        used = [m for m in merged if variant in m["variants"]]
        for arm in arms:
            for track in data.TRACKS:
                p = pair(used, variant, variant + arm, track)
                rows.append(
                    {
                        "variant": variant,
                        "arm": arm,
                        "track": track,
                        "n": p.n,
                        "no_repairs": sum(
                            m["variants"][variant][track]["r0"]["correct"] for m in used
                        ),
                        "recorded": p.baseline_correct,
                        "correct": p.other_correct,
                        "gained": p.gained,
                        "lost": p.lost,
                        "p": round(p.p, 6),
                    }
                )
    return rows


def accuracy_by_question(
    reports: Sequence[tuple[dict[str, Any], dict[str, Any]]], arms: Sequence[str]
) -> list[dict[str, Any]]:
    """Accuracy with the question as the unit, over all variants (Any: JSON).

    Post hoc: the committed rule reads whether repairs run and gives accuracy no vote.
    A question gains when more of the variants that ran it are right than as recorded.
    """
    rows = []
    for arm in arms:
        for track in data.TRACKS:
            net: Counter[int] = Counter()
            for base, repair in reports:
                for name, tracks in base["variants"].items():
                    if name + arm not in repair["variants"]:
                        continue
                    for v in tracks[track]["verdicts"]:
                        net[v["id"]] -= v["correct"]
                    for v in repair["variants"][name + arm][track]["verdicts"]:
                        net[v["id"]] += v["correct"]
            gained = sorted(q for q, n in net.items() if n > 0)
            lost = sorted(q for q, n in net.items() if n < 0)
            rows.append(
                {
                    "arm": arm,
                    "track": track,
                    "gained": gained,
                    "lost": lost,
                    "p": round(mcnemar_exact(len(gained), len(lost)), 6),
                }
            )
    return rows


# --- hints and owners, from PostgreSQL -----------------------------------------------------------


def counted_statements() -> dict[str, dict[str, Any]]:
    """The recorded executions the hints were counted on before the run, by key (Any: JSON).

    The committed file names them. The run then recorded failures of its own in the same
    store, and counting those too would change a number the rule was written from.
    """
    executions = load_executions(EXECUTIONS)
    document = json.loads(HINTS.read_text("utf-8"))
    return {s["key"]: executions[s["key"]] for s in document["statements"]}


def count_hints() -> dict[str, Any]:
    """Each statement of :func:`counted_statements`, asked again on PostgreSQL (Any: JSON)."""
    settings = get_settings()
    catalogs = load_catalogs()
    conninfo = bird_conninfo(settings, as_reader=True)
    executor = PostgresExecutor(
        conninfo,
        statement_timeout_ms=TIMEOUT_MS,
        row_cap=ROW_CAP,
        cost_ceiling=None,
        max_result_bytes=None,
        parallel=False,
    )
    with psycopg.connect(conninfo) as conn:
        version = conn.info.parameter_status("server_version")
    statements = []
    for key, record in sorted(counted_statements().items()):
        error = record["error"]
        try:
            executor.run(record["sql"])
        except ExecutionError as exc:
            if (exc.message, exc.sqlstate) != (error["message"], error["sqlstate"]):
                raise ValueError(f"{key[:12]}: {exc.message!r} != {error['message']!r}") from exc
            name = missing_column(exc)
            if name is None:
                raise ValueError(f"{key[:12]}: no column name in {exc.message!r}") from exc
            statements.append(
                {
                    "key": key,
                    "database": record["database"],
                    "message": exc.message,
                    "hint": exc.hint,
                    "owners": list(owners(catalogs[record["database"]], name)),
                }
            )
        else:
            raise ValueError(f"{key[:12]}: the recorded error did not happen again")
    return {"server_version": version, "statements": statements}


# --- the control: does this machine still give the recorded replies? -----------------------------


class Collect:
    """Replays, and keeps each repair request it was asked with its recorded reply."""

    def __init__(self, inner: Provider) -> None:
        self.inner = inner
        self.name, self.model = inner.name, inner.model
        self.repairs: dict[str, tuple[ModelRequest, ModelResponse]] = {}

    def complete(self, request: ModelRequest) -> ModelResponse:
        response = self.inner.complete(request)
        if len(request.messages) > 1:
            self.repairs[request.fingerprint()] = (request, response)
        return response


def control(calls: int = CONTROL_CALLS) -> dict[str, Any]:
    """Ask the ``calls`` recorded repairs with the smallest fingerprints again, live (Any: JSON).

    The arms' new repairs are answered on this machine and compared with repairs
    recorded on another day. A reply that changes for no other reason is noise in
    that comparison, and this counts it.
    """
    collect = Collect(FakeProvider(MODEL_RECORDINGS))
    for subset, variants in VARIANTS.items():
        harness = replay_harness(subset)
        harness.provider = collect
        for variant in variants:
            for track in data.TRACKS:
                for q in data.select(data.questions(track), subset):
                    harness.predict(q, Variant.parse(variant))
    live = OllamaProvider(MODEL, url=get_settings().ollama_url)
    rows = []
    for fingerprint in sorted(collect.repairs)[:calls]:
        request, recorded = collect.repairs[fingerprint]
        started = time.perf_counter()
        try:
            text, sql = (reply := live.complete(request)).text, str(reply.data.get("sql"))
        except InvalidOutput as exc:
            text, sql = str(exc), ""
        rows.append(
            {
                "fingerprint": fingerprint,
                "same_text": text == recorded.text,
                "same_sql": sql == str(recorded.data.get("sql")),
                "recorded_s": round(recorded.latency_ms / 1000, 1),
                "live_s": round(time.perf_counter() - started, 1),
            }
        )
        print(json.dumps(rows[-1]), flush=True)
    return {"model": MODEL, "calls": rows}


# --- tables ----------------------------------------------------------------------------------


def _arm(arm: str) -> str:
    return f"`{arm}`" if arm else "as recorded"


def hints_table(document: Mapping[str, Any]) -> str:
    rows = document["statements"]
    hinted = [r for r in rows if r["hint"]]
    owned = [r for r in rows if r["owners"]]
    both = sum(bool(r["hint"]) and bool(r["owners"]) for r in rows)
    neither = sum(not r["hint"] and not r["owners"] for r in rows)
    return "\n".join(
        [
            "| Distinct statements recorded with an unknown-column error | Count |",
            "|---|---:|",
            f"| Asked again on PostgreSQL {document['server_version'].split(' ')[0]}: "
            f"same error | {len(rows)} |",
            f"| PostgreSQL sends a hint | {len(hinted)} |",
            f"| A table in the catalog has a column of the missing name | {len(owned)} |",
            f"| Both / neither | {both} / {neither} |",
            f"| Owning columns per owned statement, most | "
            f"{max(len(r['owners']) for r in owned)} |",
        ]
    )


def questions_table(a: Mapping[str, Any]) -> str:
    arms = list(next(iter(a["by_question"].values()))["runs"])
    lines = [
        "| Question | Subset | Chains | " + " | ".join(f"Run, {_arm(x)}" for x in arms) + " |",
        "|---:|---|---:|" + "---:|" * len(arms),
    ]
    for q, row in a["by_question"].items():
        cells = []
        for arm in arms:
            delta = row["runs"][arm] - row["runs"][""]
            cells.append(f"{row['runs'][arm]}" + (f" ({delta:+d})" if delta else ""))
        lines.append(f"| {q} | {row['subset']} | {row['chains']} | " + " | ".join(cells) + " |")
    total = {arm: sum(r["runs"][arm] for r in a["by_question"].values()) for arm in arms}
    lines.append(
        f"| **{a['questions']}** | | **{a['chains']}** | "
        + " | ".join(f"**{total[arm]}**" for arm in arms)
        + " |"
    )
    return "\n".join(lines)


def variants_table(a: Mapping[str, Any]) -> str:
    arms = list(next(iter(a["by_variant"].values()))["runs"])
    lines = [
        "| Variant | Chains | " + " | ".join(f"Run, {_arm(x)}" for x in arms) + " |",
        "|---|---:|" + "---:|" * len(arms),
    ]
    for name, row in a["by_variant"].items():
        cells = " | ".join(str(row["runs"][arm]) for arm in arms)
        lines.append(f"| `{name}` | {row['chains']} | {cells} |")
    return "\n".join(lines)


def rule_table(a: Mapping[str, Any]) -> str:
    lines = [
        "| Setting | Questions improved | Worsened | Sign test, p | The rule says "
        "| Chains rescued / broken | Rescued answers, official: right / wrong "
        "| Corrected: right / wrong | First repairs told more | Input tokens added, mean / max |",
        "|---|---:|---:|---:|---|---:|---:|---:|---:|---:|",
    ]
    for arm, r in a["arms"].items():
        graded, tokens = r["graded"], r["tokens"]
        lines.append(
            f"| `{arm}` | {len(r['improved'])} | {len(r['worsened'])} | {r['p']:.4f} | "
            f"**{r['verdict']}** | {r['rescued']} / {r['broken']} | "
            + " | ".join(f"{graded[t]['right']} / {graded[t]['wrong']}" for t in data.TRACKS)
            + f" | {tokens['told_more']} of {tokens['first_repairs']} | "
            f"{tokens['mean_added']:.0f} / {tokens['max_added']} |"
        )
    return "\n".join(lines)


def accuracy_table(rows: Sequence[Mapping[str, Any]]) -> str:
    lines = [
        "| Variant | Track | n | No repairs | As recorded | "
        + " | ".join(f"`{arm}`: EX, +gained -lost (p)" for arm in ARMS)
        + " |",
        "|---|---|---:|---:|---:|" + "---:|" * len(ARMS),
    ]
    for variant in VARIANTS["dev50"]:
        for track in data.TRACKS:
            mine = [r for r in rows if (r["variant"], r["track"]) == (variant, track)]
            cells = [
                f"{r['correct']}, +{r['gained']} -{r['lost']} ({r['p']:.2f})"
                for arm in ARMS
                for r in mine
                if r["arm"] == arm
            ]
            lines.append(
                f"| `{variant}` | {track} | {mine[0]['n']} | {mine[0]['no_repairs']} | "
                f"{mine[0]['recorded']} | " + " | ".join(cells) + " |"
            )
    return "\n".join(lines)


def resent_table(a: Mapping[str, Any]) -> str:
    lines = [
        "| Repairs | Chains | First repair is the failed statement again | Of those, never run "
        "| Chains stuck that way as recorded that now run |",
        "|---|---:|---:|---:|---:|",
    ]
    for arm, r in a["resent"].items():
        rescued = r["rescued_from_resent"] if arm else "-"
        lines.append(
            f"| {_arm(arm)} | {a['chains']} | {r['resent']} | {r['resent_and_failed']} | "
            f"{rescued} |"
        )
    return "\n".join(lines)


def by_question_table(rows: Sequence[Mapping[str, Any]]) -> str:
    lines = [
        "| Setting | Track | Questions gained | Lost | Sign test, p (exploratory) |",
        "|---|---|---:|---:|---:|",
    ]
    for r in rows:
        lines.append(
            f"| `{r['arm']}` | {r['track']} | {len(r['gained'])} | {len(r['lost'])} | "
            f"{r['p']:.4f} |"
        )
    return "\n".join(lines)


PENDING = "Not run yet."


def build() -> tuple[dict[str, Any], dict[str, str]]:
    """The analysis document and RESULTS.md's tables, from committed files alone."""
    found = [_reports(subset) for subset in VARIANTS]
    reports = [r for r in found if r is not None]
    arms = ARMS if len(reports) == len(VARIANTS) else ()
    # One process per subset: each replay is CPU-bound and independent of the other.
    with ProcessPoolExecutor(max_workers=len(VARIANTS)) as pool:
        chains = [c for found in pool.map(partial(_replay, ("", *arms)), VARIANTS) for c in found]
    document = analyse(chains, arms)
    document["accuracy"] = accuracy_rows(reports, arms) if arms else []
    document["accuracy_by_question"] = accuracy_by_question(reports, arms)
    tables = {
        "hints": hints_table(json.loads(HINTS.read_text("utf-8"))),
        "questions": questions_table(document),
        "variants": variants_table(document),
        "rule": rule_table(document) if arms else PENDING,
        "accuracy": accuracy_table(document["accuracy"]) if arms else PENDING,
        "resent": resent_table(document),
        "by-question": by_question_table(document["accuracy_by_question"]) if arms else PENDING,
    }
    return document, tables


def splice(text: str, tables: Mapping[str, str]) -> str:
    for name, table in tables.items():
        block = re.compile(rf"(<!-- repair:{name} -->\n).*?(<!-- /repair:{name} -->)", re.DOTALL)
        if not block.search(text):
            raise ValueError(f"RESULTS.md has no <!-- repair:{name} --> block")
        text = block.sub(partial(_between, table), text)
    return text


def _between(table: str, match: re.Match[str]) -> str:
    return f"{match.group(1)}{table}\n{match.group(2)}"


def _dump(document: Mapping[str, Any]) -> str:
    return json.dumps(document, indent=1, ensure_ascii=False) + "\n"


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument(
        "command", nargs="?", choices=["analyse", "hints", "control"], default="analyse"
    )
    parser.add_argument("--check", action="store_true", help="fail if a committed file is stale")
    args = parser.parse_args(argv)
    configure_logging(get_settings().log_format, "ERROR")
    if args.command == "hints":
        HINTS.write_text(_dump(count_hints()), encoding="utf-8")
        print(hints_table(json.loads(HINTS.read_text("utf-8"))))
        return 0
    if args.command == "control":
        CONTROL.write_text(_dump(control()), encoding="utf-8")
        return 0
    try:
        document, tables = build()
    except RecordingMissing as exc:
        print(f"a repair was never recorded: {exc}", file=sys.stderr)
        return 1
    current = RESULTS_MD.read_text("utf-8")
    rendered = splice(current, tables)
    if args.check:
        if rendered != current or not OUT.exists() or OUT.read_text("utf-8") != _dump(document):
            print("stale: run `uv run python -m eval.bird.repair`", file=sys.stderr)
            return 1
        print("bird-repair.json and RESULTS.md's repair tables match the replay")
        return 0
    OUT.write_text(_dump(document), encoding="utf-8")
    RESULTS_MD.write_text(rendered, encoding="utf-8")
    print(
        f"{document['chains']} chains on {document['questions']} questions; chosen: "
        f"{document['chosen']!r}"
    )
    for name in ("variants", "rule", "accuracy"):
        print(tables[name], end="\n\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
