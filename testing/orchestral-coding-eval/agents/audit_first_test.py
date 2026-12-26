"""One diagnostic block on the recorded pre-edit request. Do not dispatch tools."""

import copy
import sys
from pathlib import Path
from unittest.mock import patch

import scratch_choice
from disclosure_choice import rebuild
from exercise_receipts import read
from exercises import HERE, sha
from meter import digest
from poll_choice import MODEL, wire

ANCHOR = "Keep fixes local unless evidence requires a wider change."
ADVICE = (
    " For regression tests, isolate each failure with a minimal counterexample. "
    "Capture each result once and inspect it without consuming data needed by later assertions."
)
ORDER = [
    ("first", n, arm)
    for n in (1, 2, 3)
    for arm in (("current", "candidate") if n % 2 else ("candidate", "current"))
]
CAP = 0.06
OUTPUT = 4096
CASES = HERE.parent / "reports/2026-12-26-audit-stages.json"


def requests(root):
    body, proof = rebuild(root)
    # End the request at the last tool result of exchange four. Retain no
    # reasoning or edits from the subsequent response or any later request.
    prefix = body["input"][:29]
    assert prefix[-1]["type"] == "function_call_output"
    assert [x.get("name") for x in prefix if x.get("type") == "function_call"] == [
        "file_read",
        "exec_command",
    ] + ["file_read"] * 7 + ["exec_command"] * 2
    assert body["model"] == MODEL and body["reasoning"]["effort"] == "medium"
    assert body["max_output_tokens"] == OUTPUT
    body["input"] = prefix
    candidate = copy.deepcopy(body)
    system = candidate["input"][0]
    assert system["role"] == "system" and system["content"].count(ANCHOR) == 1
    system["content"] = system["content"].replace(ANCHOR, ANCHOR + ADVICE)
    data = {("first", "current"): body, ("first", "candidate"): candidate}
    assert len(wire(candidate)) - len(wire(body)) == len(ADVICE.encode())
    assert read(CASES)["clients"]["orch"]["steps"][0]["compiler_errors"] == ["E0382"]
    return {
        "scope": "One new decision from the same provider pre-edit history, with local paths replaced. No new commands, no retries. Do not credit an incomplete proposal, a production-only edit, a compile failure or a reference failure as an effective first test. Not an end-to-end or speed comparison.",
        "gate": "Primary screen: a completed first batch of applicable edits with a new CLI test, passing on the independent reference and detecting all seven single faults by assertion. Candidate needs at least 2/3 hits, two more than current and no loss of compilable first tests. If met, require transfer before adoption. Otherwise stop this hypothesis.",
        **proof,
        "model": MODEL,
        "effort": "medium",
        "output": OUTPUT,
        "cap": CAP,
        "stage_report": sha(CASES),
        "hint": ADVICE,
        "order": ORDER,
        "requests": {k: digest(wire(b).decode()) for (_, k), b in data.items()},
        "scripts": {
            k: sha(HERE / k)
            for k in (
                "audit_first_test.py",
                "audit_stage_controls.py",
                "audit_stage_replay.py",
                "disclosure_choice.py",
                "idle_input.py",
                "scratch_choice.py",
                "idle_choice.py",
                "idle_apply.py",
                "meter.py",
                "tool_footprint.py",
            )
        },
    }, data


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    root, out, *args = sys.argv[1:]
    with patch.multiple(
        scratch_choice, requests=requests, ROSTER=ORDER, CAP=CAP, OUTPUT=OUTPUT
    ):
        scratch_choice.run(Path(root).resolve(), Path(out).resolve(), *args)
