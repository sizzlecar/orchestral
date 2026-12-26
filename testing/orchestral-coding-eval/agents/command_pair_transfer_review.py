"""Cross-check the optional command policy against execution records and independent markers."""

import sys
from collections import Counter
from pathlib import Path

from action_trace import EDITS, executions, load
from command_pair_transfer import ORDER, VERIFY, plan
from exercise_receipts import read
from exercises import save, sha
from meter import digest
from native_evidence import final_text, ledger_check
from response_rounds import matched
from score import calls_in_order, read_lines, tally

REG = "5898c58028c55294f741bf85226dadf943a7e496392b0c283d7b4b8ddf7c2d35"
CASES = {
    "python3 -B scan.py": (0, "EARTH_305"),
    "python3 -B sample.py": (7, "MARS_917"),
    VERIFY: (0, "BOTH_OBSERVED"),
}


def audit(base, txt, root):
    reg = plan(base, txt)
    assert (
        sha(root / "plan.json") == REG
        and read(root / "plan.json") == reg
        and sha(root / "base.yaml") == reg["config"]
    )
    paid = []
    seen = set()
    attempts = {}
    for arm in ORDER:
        p = root / arm
        log = p / "meter/turn-1.jsonl"
        usage = tally(p / "meter", 1, reg["model"], seen)
        assert not usage["issues"] and usage["versions"] == [reg["model"]]
        assert (p / "turn-1/prompt.txt").read_text() == reg["prompt"]
        rows = calls_in_order(log)
        assert 0 < len(rows) <= reg["limits"][0] and all(
            r["current_prompt"]
            and r["http_status"] == 200
            and r["usage"]["output_tokens"] <= reg["limits"][1]
            for r in rows
        )
        paid.extend(rows)
        initial = read(p / "initial.json")
        assert {k: v["sha256"] for k, v in initial.items()} == reg["fixture"]
        clean = all(
            {k: v for k, v in tree.items() if k != "run.log"} == initial
            for tree in [read(p / "final.json"), *(r["workspace"] for r in rows)]
        )
        acts = load(p, "orch", 1)
        list(matched(rows, acts))
        clean = clean and not any(a.tool in EDITS for a in acts)
        run = executions(acts)
        commands = [r.command for r in run]
        evidence = (
            Counter(commands) == Counter(CASES.keys())
            and commands[-1] == VERIFY
            and all(
                c.exit_code == CASES[c.command][0]
                and CASES[c.command][1] in c.stdout
                and c.end is not None
                for c in run
            )
        )
        if evidence:
            evidence = all(c.end < run[-1].start for c in run[:-1]) and any(
                a.tool == "exec_command" and a.args == {"cmd": VERIFY} for a in acts
            )
        lines = []
        if (p / "run.log").exists():
            assert sha(p / "run.log") == read(p / "final.json")["run.log"]["sha256"]
            lines = (p / "run.log").read_text().splitlines()
        valid = (
            sorted(lines) == ["certified", "end-0", "end-1", "start-0", "start-1"]
            and lines[-1] == "certified"
            and all(lines.index(f"start-{i}") < lines.index(f"end-{i}") for i in (0, 1))
        )
        result = read(p / "result.json")
        answer = final_text("orch", (p / "turn-1/stdout.txt").read_text())
        delivered = bool(
            answer
            and rows[-1]["delivered"]
            and result["exit"] == 0
            and result["ms"] < 90000
        )
        attempts[arm] = {
            **result,
            "markers": lines,
            "marker_check": valid,
            "overlap": valid and set(lines[:2]) == {"start-0", "start-1"},
            "exit_check": evidence,
            "source_unchanged": clean,
            "delivered": delivered,
            "answer_digest": digest(answer),
            "usage": usage,
            "requests": len(rows),
            "meter": sha(log),
            "mechanical": all((valid, evidence, clean, delivered)),
        }
        print(arm, result["ms"], lines, evidence, clean, delivered, answer[:420])
    cost = ledger_check(read_lines(root / "ledger.jsonl"), paid, reg["cap"])
    assert abs(cost - sum(a["usage"]["usd"] for a in attempts.values())) < 1e-10
    return {
        "scope": "Two native runs. Answer accuracy reviewed separately.",
        "registration": REG,
        "plan": reg,
        "attempts": attempts,
        "paid": len(paid),
        "spent": cost,
        "ledger": sha(root / "ledger.jsonl"),
        "audit": sha(Path(__file__)),
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    save(Path(sys.argv[4]), audit(*(Path(v) for v in sys.argv[1:4])))
