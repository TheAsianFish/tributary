"""What a repair is told: PostgreSQL's hint and the tables that own a missing column."""

from __future__ import annotations

import pytest

from tests.unit.agent_doubles import FakeExecutor, ScriptedProvider, draft, result
from tributary.agent.catalog import Catalog, Column, Table
from tributary.agent.execute import ExecutionError
from tributary.agent.guard import Guard
from tributary.agent.planner import Planner, repair_message
from tributary.agent.repair import MAX_OWNERS, missing_column, owners, repair_notes

HINT = 'Perhaps you meant to reference the column "sets.name".'
MISSING = ExecutionError("database", 'column "frameversion" does not exist', "42703", HINT)


def tbl(name: str, *columns: str) -> Table:
    return Table("cards", name, "", tuple(Column(c, "text", "") for c in columns), (), (), ())


CATALOG = Catalog(
    (tbl("cards", "id", "frameVersion"), tbl("sets", "id", "name"), tbl("order", "School Name")),
    "information_schema",
)


@pytest.mark.parametrize(
    ("message", "name"),
    [
        ('column "mtgocode" does not exist', "mtgocode"),
        ("column t1.link_to_event does not exist", "link_to_event"),
        ("column t2.Examination Date does not exist", "Examination Date"),
        ("column t1.Rate (K-12.5) does not exist", "Rate (K-12.5)"),
    ],
)
def test_the_missing_name_is_read_from_both_spellings_of_the_error(message: str, name: str) -> None:
    assert missing_column(ExecutionError("database", message, "42703")) == name


def test_other_errors_name_no_missing_column() -> None:
    assert missing_column(ExecutionError("database", 'column "x" does not exist', "42P01")) is None
    assert missing_column(ExecutionError("database", "something else", "42703")) is None


def test_owners_ignore_case_and_are_quoted_as_sql_needs() -> None:
    assert owners(CATALOG, "frameversion") == ('cards.cards."frameVersion"',)
    assert owners(CATALOG, "school name") == ('cards."order"."School Name"',)
    assert owners(CATALOG, "id") == ("cards.cards.id", "cards.sets.id")
    assert owners(CATALOG, "nope") == ()


def test_each_note_has_its_own_setting() -> None:
    hint = f"Hint: {HINT}"
    owner = 'A column of that name exists in: cards.cards."frameVersion".'
    assert repair_notes(MISSING, CATALOG, hint=False, owning_tables=False) == ()
    assert repair_notes(MISSING, CATALOG, hint=True, owning_tables=False) == (hint,)
    assert repair_notes(MISSING, CATALOG, hint=False, owning_tables=True) == (owner,)
    assert repair_notes(MISSING, CATALOG, hint=True, owning_tables=True) == (hint, owner)


def test_nothing_is_added_when_nothing_is_known() -> None:
    unknown = ExecutionError("database", 'column "nope" does not exist', "42703")
    assert repair_notes(unknown, CATALOG, hint=True, owning_tables=True) == ()


def test_a_column_in_every_table_does_not_flood_the_message() -> None:
    wide = Catalog(tuple(tbl(f"t{i}", "id") for i in range(MAX_OWNERS + 3)), "information_schema")
    error = ExecutionError("database", 'column "id" does not exist', "42703")
    (line,) = repair_notes(error, wide, hint=False, owning_tables=True)
    assert line.count("cards.t") == MAX_OWNERS
    assert line.endswith("and 3 more.")


BAD, GOOD = "SELECT frameVersion FROM cards.cards", "SELECT id FROM cards.cards"


@pytest.mark.parametrize(
    ("hint", "owning", "notes"),
    [
        (False, False, 0),
        (True, False, 1),
        (True, True, 2),
    ],
)
def test_the_planner_sends_what_it_was_told_to_and_keeps_the_error(
    hint: bool, owning: bool, notes: int
) -> None:
    provider = ScriptedProvider([draft(BAD), draft(GOOD)])

    class Failing(FakeExecutor):
        def run(self, query: str):  # type: ignore[no-untyped-def]
            if "frameVersion" in query:
                raise MISSING
            return result()

    planner = Planner(
        provider,
        Guard(CATALOG.relations(), max_rows=1000),
        Failing(),
        CATALOG,
        repair_hint=hint,
        repair_owners=owning,
    )
    outcome = planner.run("Which frame?")

    sent = provider.requests[1].messages[-1].content
    expected = repair_notes(MISSING, CATALOG, hint=hint, owning_tables=owning)
    assert len(expected) == notes
    assert sent == repair_message(MISSING.feedback(), expected)
    # What the caller is shown stays the database's error; the notes are the model's.
    assert outcome.attempts[0].error == MISSING.feedback()
    assert outcome.attempts[0].failure is MISSING


def test_the_default_message_is_byte_for_byte_the_recorded_one() -> None:
    assert repair_message("PostgreSQL error (SQLSTATE 42703): boom") == (
        "That query did not work.\nPostgreSQL error (SQLSTATE 42703): boom\n"
        "Write a corrected query for the same question, as the same JSON object."
    )
