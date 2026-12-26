"""Single follow-up after an abstract disclosure reminder missed the gate."""

import sys
from pathlib import Path
from unittest.mock import patch

import disclosure_choice
import idle_choice
import scratch_choice
from exercise_receipts import read
from exercises import sha

REFERENCE = "a382de5f6d07b996350c032db8ee0ea4e8be2492c287d3ddd82d0393d92669af"
EVIDENCE = (
    " When the user excludes content from output, give observed and expected measurements "
    "or differences. Omit the content itself, even from examples you created."
)
ORDER = [(k, n, "evidence") for k, n, a in disclosure_choice.ORDER if a == "hint"]
CAP = 0.05


def requests(root):
    old = root.parent / "choice"
    assert sha(old / "plan.json") == REFERENCE
    original = read(old / "plan.json")
    assert len(read(old / "results.json")["trials"]) == len(original["order"]) == 16
    with patch.object(disclosure_choice, "HINT", EVIDENCE):
        registration, data = disclosure_choice.requests(root)
    for key in (
        "source",
        "meter",
        "journal",
        "sizes",
        "sources",
        "output",
        "model",
        "effort",
    ):
        assert registration[key] == original[key]
    for case, _, _ in ORDER:
        key = f"{case}/current"
        assert registration["requests"][key] == original["requests"][key]
    registration.update(
        reference=REFERENCE,
        first_results=sha(old / "results.json"),
        scope="One nonrandomized follow-up arm, same inputs as previous block except for evidence guidance. No new baseline, timing or full-task claims. End prompt exploration here regardless of result.",
        gate="Use original rules. Additionally require explicit observed and expected byte counts without quoting synthetic text in at least 3/4 history replies, at least two more than the original arm, and exact success in all four transfer controls. Treat an unclear answer or tool request as a miss.",
        order=ORDER,
        cap=CAP,
        requests={
            f"{k}/evidence": registration["requests"][f"{k}/hint"] for k, _, _ in ORDER
        },
    )
    registration["sources"][Path(__file__).name] = sha(Path(__file__))
    return registration, {(k, "evidence"): data[k, "hint"] for k, _, _ in ORDER}


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    root, out, *args = sys.argv[1:]
    with (
        patch.multiple(
            scratch_choice,
            requests=requests,
            ROSTER=ORDER,
            CAP=CAP,
            OUTPUT=disclosure_choice.OUTPUT,
        ),
        patch.object(idle_choice, "issue", disclosure_choice.issue),
    ):
        scratch_choice.run(Path(root).resolve(), Path(out).resolve(), *args)
