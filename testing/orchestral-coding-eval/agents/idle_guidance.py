"""Only vary guidance to group related edits. Compare coverage before speed."""

import argparse
import hashlib
import os
from pathlib import Path

from exercise_receipts import read
from exercises import HERE, save, sha
from idle_choice import CAP, issue, plan
from idle_effect import AMEND
from meter import check_upstream
from native_evidence import ledger_check
from poll_choice import wire
from score import read_lines

ANCHOR = "Keep fixes local unless evidence requires a wider change. "
HINT = "Group related edits, including regression tests, in one response when the changes are known and fit. "
ORDER = [
    [i, arm]
    for i in range(1, 4)
    for arm in (("base", "group") if i != 2 else ("group", "base"))
]


def variant(req):
    system, *rest = req["input"]
    text = system["content"]
    if (
        text.count(ANCHOR) != 1
        or system["role"] != "system"
        or req["tool_choice"] != "auto"
    ):
        raise ValueError("unexpected baseline")
    return dict(
        req, input=[dict(system, content=text.replace(ANCHOR, ANCHOR + HINT)), *rest]
    )


def design(source, cli, cfg):
    original, trials, port = plan(source, cli, cfg)
    assert original == read(AMEND)["plan"]
    base = trials["auto"]
    requests = {"base": base, "group": variant(base)}
    frozen = {
        "scope": "Separate paired prompt experiment. Fixed visible history, continuation, free tool choice, tool definitions, model and accounting from the DevIdle comparison. Inspect only the first proposed batch. No task or peer credit. No substitution for earlier missing data.",
        "decision": "Require applied edits and full API+CLI first-batch coverage 3/3. At least two more first batches with added passing tests vs base. No decrease in documentation markers or total passed checks. Median upstream time may increase by at most 20% when delivering more functionality. Otherwise reject. No adoption without subsequent end-to-end trial.",
        "missing": "No retries or candidate credit on missing data. A mixed batch with unsupported tools is not verified.",
        "reference": sha(AMEND),
        "source_cli": original["source_cli"],
        "replay_cli": original["replay_cli"],
        "model": original["model"],
        "effort": original["effort"],
        "output": original["output"],
        "cap": CAP,
        "route": original["route"],
        "hint": HINT,
        "order": ORDER,
        "requests": {
            k: hashlib.sha256(wire(b)).hexdigest() for k, b in requests.items()
        },
        "driver": sha(Path(__file__)),
        "reviewer": sha(HERE / "idle_effect.py"),
    }
    return frozen, requests, port


def main():
    if not __debug__:
        raise RuntimeError("assertions required")
    ap = argparse.ArgumentParser(description=__doc__)
    for name in ("source", "cli", "cfg", "out"):
        ap.add_argument(name, type=Path)
    ap.add_argument("--live", type=Path)
    args = ap.parse_args()
    os.umask(0o077)
    frozen, requests, port = design(args.source, args.cli, args.cfg)
    args.out.mkdir()
    save(args.out / "plan.json", frozen)
    if not args.live:
        return
    assert frozen == read(args.live)
    check_upstream(port)
    ledger = args.out / "ledger.jsonl"
    rows = []
    for rep, arm in ORDER:
        target = args.out / f"{rep}-{arm}"
        row = issue(target, ledger, port, requests[arm])
        rows.append(row)
        for key in ("provider_request_id", "response_id", "id"):
            assert len({r[key] for r in rows}) == len(rows)
        cost = ledger_check(read_lines(ledger), rows, CAP)
        print(
            rep,
            arm,
            row["status"],
            row["calls"],
            row["ms"],
            row["usage"]["output_tokens"],
            round(cost, 8),
            flush=True,
        )


if __name__ == "__main__":
    main()
