"""What a repair can be told beyond the error's own sentence.

The planner sends a failed query back to the model with the database's error
(:func:`tributary.agent.planner.repair_message`). Two more facts can go with
it, each behind its own setting:

- **the hint** PostgreSQL attached to the error (``Perhaps you meant to
  reference the column "cards.frameVersion".``). The server only looks at the
  tables the failing statement already reads, so a query that picked the wrong
  table gets none, or a misleading one;
- **the owners** of a missing column: every table in the agent's catalog that
  has a column of that name, whichever tables the statement read. The catalog
  is what the guard admits, so this never names a table the agent may not read.

Both answer "which one, then?" after "that column does not exist".
"""

from __future__ import annotations

import re

from tributary.agent.catalog import Catalog, quote_ident
from tributary.agent.execute import ExecutionError

UNDEFINED_COLUMN = "42703"
# A column such as "id" can be in every table of a wide schema; past this many the list
# says nothing about which one was meant.
MAX_OWNERS = 8

# PostgreSQL quotes an unqualified name and leaves a qualified one bare, spaces and all:
#   column "mtgocode" does not exist / column t2.Examination Date does not exist
_UNQUALIFIED = re.compile(r'^column "(?P<name>.+)" does not exist$', re.DOTALL)
_QUALIFIED = re.compile(r"^column (?P<table>[^.]+)\.(?P<name>.+) does not exist$", re.DOTALL)


def missing_column(error: ExecutionError) -> str | None:
    """The column name an undefined-column error is about, without its table."""
    if error.sqlstate != UNDEFINED_COLUMN:
        return None
    match = _UNQUALIFIED.match(error.message) or _QUALIFIED.match(error.message)
    return match.group("name") if match else None


def owners(catalog: Catalog, name: str) -> tuple[str, ...]:
    """Every ``schema.table.column`` whose column is ``name`` in any case, quoted for SQL.

    Case is ignored because it is a common reason for the error: an unquoted
    ``frameVersion`` reaches PostgreSQL as ``frameversion``.
    """
    folded = name.lower()
    return tuple(
        f"{quote_ident(t.schema)}.{quote_ident(t.name)}.{quote_ident(c.name)}"
        for t in catalog.tables
        for c in t.columns
        if c.name.lower() == folded
    )


def repair_notes(
    error: ExecutionError, catalog: Catalog, *, hint: bool, owning_tables: bool
) -> tuple[str, ...]:
    """The lines to add after the error; none when nothing more is known."""
    lines = []
    if hint and error.hint:
        lines.append(f"Hint: {error.hint}")
    if owning_tables and (name := missing_column(error)) is not None:
        found = owners(catalog, name)
        if found:
            more = f" and {len(found) - MAX_OWNERS} more" if len(found) > MAX_OWNERS else ""
            lines.append(
                "A column of that name exists in: " + ", ".join(found[:MAX_OWNERS]) + more + "."
            )
    return tuple(lines)


__all__ = ["MAX_OWNERS", "UNDEFINED_COLUMN", "missing_column", "owners", "repair_notes"]
