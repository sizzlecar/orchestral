"""Describe timing by downstream check choice in the registered historical traces."""

import re
import sys
from collections import Counter
from pathlib import Path
from statistics import median

from action_trace import executions, load
from exercise_receipts import read
from exercises import HERE, save, sha
from native_evidence import final_text
from response_rounds import matched
from score import calls_in_order
from verification_paths import CROSS, TEST, main

INDEX = HERE.parent / "reports/2026-12-26-verification-paths.json"
MENTION = re.compile(
    r"\bcli\b|agent_live_e2e|orchestral-cli|oversized_instructions", re.IGNORECASE
)


def earlier_passes(folder, arm, cutoff):
    # Exclude the proposing batch even when it contains several distinct commands.
    counts = []
    for turn in range(1, cutoff[0] + 1):
        calls = calls_in_order(folder / f"meter/turn-{turn}.jsonl")
        groups = matched(calls, load(folder, arm, turn))
        earlier = [
            action
            for step, (_, _, batch) in enumerate(groups, 1)
            if [turn, step] < cutoff
            for action in batch
        ]
        for cmd in executions(earlier):
            if cmd.exit_code != 0 or not TEST.search(cmd.command):
                continue
            counts.extend(
                int(n)
                for n in re.findall(
                    r"^test result: ok\. (\d+) passed; 0 failed;",
                    cmd.stdout + "\n" + cmd.stderr,
                    re.MULTILINE,
                )
                if int(n)
            )
    return counts


def describe(rows):
    passed = [r["ms"] for r in rows if r["status"] == "passed"]
    return {
        "attempts": len(rows),
        "binaries": len({r["binary"] for r in rows}),
        "status": dict(Counter(r["status"] for r in rows)),
        "passed_median_ms": median(passed) if passed else None,
        "first_turn_mentions_cli": sum(r["mentioned"] for r in rows),
        "earlier_86_and_5": sum(
            {86, 5}.issubset(r["prior_pass_counts"] or []) for r in rows
        ),
    }


def analyze(roots):
    index = read(INDEX)
    if main(roots) != index:
        raise ValueError("historical traces differ from retained index")
    folders = {}
    for root in roots:
        jobs = root / "jobs"
        for client in sorted(jobs.glob("client-*")) or [jobs]:
            for folder in (client / CROSS).glob("attempt-*"):
                folders[sha(folder / "meter/manifest.json")] = folder
    rows = []
    for item in index["rows"]:
        if "gap" in item:
            continue
        arm = item["arm"]
        folder = folders[item["manifest"]]
        attempt = read(folder / "result.json")
        answer = final_text(arm, (folder / "turn-1/stdout.txt").read_text())
        cli = item["cli"]
        rows.append(
            {
                **{k: item[k] for k in ("manifest", "arm", "binary", "status")},
                "ms": sum(t["elapsed_ms"] for t in attempt["turns"]),
                "mentioned": bool(MENTION.search(answer)),
                "prior_pass_counts": earlier_passes(folder, arm, cli["at"])
                if cli
                else None,
            }
        )
    return {
        "scope": "One public repair, historical versions pooled. Grouped by proposal, not execution. Both turns, passed-only median. Earlier successful cargo test output counts are observations, not test identities. No causal or stage claim.",
        "index": sha(INDEX),
        "driver": sha(Path(__file__)),
        "excluded": len(index["rows"]) - len(rows),
        "summary": {
            arm: {
                label: describe(
                    [
                        r
                        for r in rows
                        if r["arm"] == arm
                        and (r["prior_pass_counts"] is not None) == present
                    ]
                )
                for label, present in (("cli", True), ("other", False))
            }
            for arm in sorted({r["arm"] for r in rows})
        },
        "rows": rows,
    }


if __name__ == "__main__":
    save(
        Path(sys.argv[2]),
        analyze([Path(x) for x in Path(sys.argv[1]).read_text().splitlines()]),
    )
