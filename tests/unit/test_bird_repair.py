"""M16's analysis: the rule, the per-question counts and the committed files."""

from __future__ import annotations

import json
from dataclasses import replace
from types import SimpleNamespace
from typing import cast

import pytest

from eval.bird import repair
from eval.bird.data import TRACKS
from eval.bird.load import load_catalogs
from eval.bird.recorded import load_executions
from eval.bird.repair import (
    Chain,
    accuracy_by_question,
    analyse,
    changed,
    choose,
    resends,
    verdict,
)
from eval.bird.run import EXECUTIONS, Prediction
from tributary.agent.execute import ExecutionError
from tributary.agent.planner import Attempt, PlanOutcome, SQLDraft
from tributary.agent.repair import missing_column, owners


@pytest.mark.parametrize(
    ("improved", "worsened", "says"),
    [
        (0, 0, "too few to tell"),
        (5, 0, "too few to tell"),  # p = 0.0625: five cannot reach the level
        (6, 0, "helps"),
        (0, 6, "hurts"),
        (7, 1, "inconclusive"),  # p = 0.0703
        (8, 1, "helps"),
        (3, 3, "inconclusive"),
    ],
)
def test_the_rule(improved: int, worsened: int, says: str) -> None:
    assert verdict(improved, worsened) == says


def test_the_choice_needs_a_setting_that_helps_and_prefers_the_shorter_on_a_tie() -> None:
    assert choose({"+h": (5, 0), "+h+o": (3, 3)}) == ""
    assert choose({"+h": (6, 0), "+h+o": (9, 1)}) == "+h+o"
    assert choose({"+h": (8, 0), "+h+o": (9, 1)}) == "+h"
    assert choose({"+h": (0, 9), "+h+o": (0, 9)}) == ""


def chain(question: int, arm: str, runs: bool, **changes: object) -> Chain:
    base = Chain(
        subset="dev50",
        question=question,
        variant="full",
        arm=arm,
        prompt=f"q{question}",
        runs=runs,
        attempts=2,
        correct=(("official", False),),
        repair_input_tokens=(1000,),
    )
    return replace(base, **changes)  # type: ignore[arg-type]


def test_a_question_counts_once_however_many_of_its_chains_change() -> None:
    chains = []
    for variant in ("full", "full+a", "full+v+f+a"):
        chains.append(chain(1, "", False, variant=variant))
        chains.append(chain(1, "+h", True, variant=variant))
    # Question 2 swaps which chain runs: the count is unchanged, so it does not vote.
    chains += [chain(2, "", True), chain(2, "", False, variant="full+a")]
    chains += [chain(2, "+h", False), chain(2, "+h", True, variant="full+a")]
    chains += [chain(3, "", True), chain(3, "+h", False)]
    assert changed(chains, "+h") == ([1], [3])


def test_an_arm_with_other_chains_is_an_error_not_a_result() -> None:
    with pytest.raises(ValueError, match="a first draft changed"):
        changed([chain(1, "", False), chain(2, "+h", True)], "+h")


def test_rescued_chains_are_split_by_whether_the_answer_is_right() -> None:
    chains = [chain(1, "", False), chain(2, "", False), chain(3, "", True)]
    chains += [
        chain(1, "+h", True, correct=(("official", True),), repair_input_tokens=(1030,)),
        chain(2, "+h", True, repair_input_tokens=(1010,)),
        chain(3, "+h", False),
    ]
    arm = analyse(chains, ("+h",))["arms"]["+h"]
    assert (arm["rescued"], arm["broken"]) == (2, 1)
    assert arm["graded"]["official"] == {"right": 1, "wrong": 1}
    assert arm["tokens"] == {
        "first_repairs": 3,
        "told_more": 2,
        "mean_added": 20.0,
        "max_added": 30,
    }


def test_a_repair_that_resends_the_failed_statement_is_counted_apart_from_its_outcome() -> None:
    chains = [chain(1, "", False, resent=True), chain(2, "", True, resent=True)]
    chains += [chain(1, "+h", True), chain(2, "+h", True)]
    resent = analyse(chains, ("+h",))["resent"]
    assert resent == {
        "": {"resent": 2, "resent_and_failed": 1, "rescued_from_resent": 0},
        "+h": {"resent": 0, "resent_and_failed": 0, "rescued_from_resent": 1},
    }


@pytest.mark.parametrize(
    ("statements", "same"),
    [
        (["SELECT a\n FROM t", "SELECT a FROM t"], True),
        (["SELECT a FROM t", "SELECT b FROM t", "SELECT a FROM t"], False),
        (["SELECT a FROM t"], False),
        ([None, None], False),
    ],
)
def test_only_the_first_repair_can_resend(statements: list[str | None], same: bool) -> None:
    attempts = [
        Attempt(None if sql is None else SQLDraft(sql=sql), None, "error") for sql in statements
    ]
    outcome = SimpleNamespace(attempts=attempts)
    assert resends(Prediction(cast(PlanOutcome, outcome), None, False)) is same


def test_accuracy_by_question_nets_the_variants_of_one_question() -> None:
    def report(**right: list[bool]) -> dict[str, object]:
        verdicts = {
            name: [{"id": i, "correct": ok} for i, ok in enumerate(oks)]
            for name, oks in right.items()
        }
        return {"variants": {n: {t: {"verdicts": v} for t in TRACKS} for n, v in verdicts.items()}}

    # Question 0 gains under two variants, 1 swaps, 2 loses; "bm25" was not run with the arm.
    base = report(full=[False, True, True], core=[False, False, True], bm25=[True, True, True])
    arm = report(**{"full+h": [True, False, False], "core+h": [True, True, True]})
    row = accuracy_by_question([(base, arm)], ("+h",))[0]
    assert (row["gained"], row["lost"], row["p"]) == ([0], [2], 1.0)


def test_the_committed_owners_follow_from_the_committed_catalogs() -> None:
    """The hints need PostgreSQL; the owners beside them are recomputed here."""
    document = json.loads(repair.HINTS.read_text(encoding="utf-8"))
    catalogs = load_catalogs()
    assert len(document["statements"]) == 48
    for row in document["statements"]:
        name = missing_column(ExecutionError("database", row["message"], "42703"))
        assert name is not None
        assert list(owners(catalogs[row["database"]], name)) == row["owners"]


def test_the_hints_are_counted_on_the_statements_recorded_before_the_run() -> None:
    """The run stored new failures beside them; asking again must not count those."""
    counted = repair.counted_statements()
    assert len(counted) == 48
    assert {r["error"]["sqlstate"] for r in counted.values()} == {"42703"}
    recorded = load_executions(EXECUTIONS).values()
    failures = [r for r in recorded if r.get("error", {}).get("sqlstate") == "42703"]
    assert len(failures) > len(counted)


def test_the_committed_analysis_is_what_the_replay_gives() -> None:
    assert repair.main(["--check"]) == 0
