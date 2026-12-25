"""The showcase's bundled data: never stale, and no headline that RESULTS.md does not have."""

from __future__ import annotations

import re
from datetime import UTC, datetime
from typing import Any

import pytest

from eval import agree
from scripts import site_data
from tributary.config import REPO_ROOT

RESULTS_MD = (REPO_ROOT / "RESULTS.md").read_text(encoding="utf-8")


def flat(text: str) -> str:
    return re.sub(r"[\s*`]+", " ", text)


def test_the_committed_site_data_is_what_the_results_say() -> None:
    assert site_data.stale() == [], "run `make site-data`"


def test_every_headline_on_the_page_is_in_results_md() -> None:
    crash, agent = site_data.crash_data(), site_data.agent_data()
    faults, ours = crash["faults"], agent["one_call"]
    theirs, today = agent["baseline"], agent["current"]
    expected = [
        f"{faults['kills']} kills across {faults['runs']} runs",
        f"{faults['events']:,} events landed exactly once in both stores",
        f"{ours['right']}.0% ({100 * ours['low']:.1f}%\u2013{100 * ours['high']:.1f}%)",
        f"| {theirs['percent']}% |",
        f"{today['system']} (BIRD's current table, the best PostgreSQL row) "
        f"| {today['questions']} | {today['percent']}% |",
    ]
    for split in (agent["warehouse"], agent["bird"]):
        for half in ("agreed", "differed"):
            right, wrong = split[f"{half}_right"], split[f"{half}_wrong"]
            expected.append(f"{right} / {right + wrong}")
        expected.append(f"{split['p_one_sided']:.1e}")
    for run in crash["runs"]:
        if run["predicted_absorbed"] is not None:
            expected.append(f"{run['predicted_absorbed']:,} / {run['recorded']['absorbed']:,}")
    text = flat(RESULTS_MD)
    assert [e for e in expected if e not in text] == []


def test_a_trace_line_keeps_its_time_and_orders_offsets_by_partition() -> None:
    start = datetime(2026, 12, 24, 9, 0, tzinfo=UTC)
    line = {
        "t": "2026-12-24T09:00:01.250000+00:00",
        "attempt": 1,
        "event": "offsets_logged",
        "batch": 0,
        "end_offsets": {"2": 30, "0": 10, "1": 20},
    }
    assert site_data.trace_event(line, start) == {
        "ms": 1250,
        "attempt": 1,
        "event": "offsets_logged",
        "batch": 0,
        "end_offsets": [10, 20, 30],
    }


@pytest.mark.parametrize("flag", ["agreed", "correct"])
def test_a_flag_its_rows_contradict_is_refused(flag: str, monkeypatch: pytest.MonkeyPatch) -> None:
    summary = site_data._read(agree.OUT)["warehouse"]
    if flag == "agreed":
        summary["questions"][0]["agreed"] = not summary["questions"][0]["agreed"]
    else:
        real = site_data._read

        def flipped(path: Any) -> dict[str, Any]:
            report = real(path)
            report["verdicts"][0]["correct"] = not report["verdicts"][0]["correct"]
            return report

        monkeypatch.setattr(site_data, "_read", flipped)
    with pytest.raises(site_data.InconsistentData, match="total-edits"):
        site_data.questions(summary)


def test_check_reports_a_stale_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(site_data, "OUT", tmp_path)
    assert site_data.main(["--check"]) == 1
    assert "crash.json" in capsys.readouterr().err
