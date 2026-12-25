"""M16's pre-registered block in RESULTS.md must stay as it was committed before the run."""

from __future__ import annotations

import hashlib

from tributary.config import REPO_ROOT

START, END = "<!-- m16:prereg -->\n", "<!-- /m16:prereg -->"
PREREG_SHA256 = "fa2bd7417572133e326d0ba43c95a46672bff15d01f54e83b08386fa92d090e0"


def test_the_m16_prereg_block_is_unchanged() -> None:
    text = (REPO_ROOT / "RESULTS.md").read_text(encoding="utf-8")
    start = text.index(START) + len(START)
    block = text[start : text.index(END, start)]
    assert hashlib.sha256(block.encode("utf-8")).hexdigest() == PREREG_SHA256
