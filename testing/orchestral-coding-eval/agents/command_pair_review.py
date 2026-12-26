"""Require native completion and single execution using the separate check markers."""

import sys
from collections import Counter
from pathlib import Path

from action_trace import EDITS, executions, load
from command_pair import COMMANDS, ORDER, registration
from exercise_receipts import read
from exercises import save, sha
from meter import digest
from native_evidence import final_text, ledger_check
from response_rounds import matched
from score import calls_in_order, read_lines, tally

REG = "215ee73b4f172dce6db9bb6679ea86614ed8dfff1fdf7e29956a0c2a3f9e36d3"


def markers(lines, independent):
    records = [line.split() for line in lines]
    if any(len(r) != 2 or not r[1].isdecimal() for r in records):
        return False, False
    times = {k: int(v) for k, v in records}
    expected = {
        f"{side}-{i}" for side in ("start", "end") for i in range(1 + int(independent))
    }
    if len(records) != len(expected) or set(times) != expected:
        return False, False
    spans = [
        (times[f"start-{i}"], times[f"end-{i}"]) for i in range(1 + int(independent))
    ]
    if not all(
        b - a >= (12_000_000_000 if independent else 300_000_000) for a, b in spans
    ):
        return False, False
    return True, independent and max(a for a, b in spans) < min(b for a, b in spans)


def audit(base, root):
    plan = registration(base)
    assert sha(root / "plan.json") == REG and read(root / "plan.json") == plan
    paid = []
    seen = set()
    out = {}
    for case, arm in ORDER:
        tag = f"{case}-{arm}"
        path = root / tag
        client = arm if arm != "policy" else "orch"
        assert (
            sha(root / f"{arm}.yaml")
            == plan["configs"]["policy" if arm == "policy" else "orch"]
        )
        initial = read(path / "initial.json")
        assert {k: v["sha256"] for k, v in initial.items()} == plan["fixtures"][case]
        assert (path / "turn-1/prompt.txt").read_text() == plan["prompts"][case]
        usage = tally(path / "meter", 1, plan["model"], seen)
        assert not usage["issues"] and usage["versions"] == [plan["model"]]
        log = path / "meter/turn-1.jsonl"
        calls = calls_in_order(log)
        assert 0 < len(calls) <= plan["limits"][0] and all(
            r["current_prompt"]
            and r["http_status"] == 200
            and r["usage"]["output_tokens"] <= plan["limits"][1]
            for r in calls
        )
        paid.extend(calls)
        actions = load(path, client, 1)
        list(matched(calls, actions))
        commands = executions(actions)
        answer = final_text(client, (path / "turn-1/stdout.txt").read_text())
        result = read(path / "result.json")
        independent = case == "independent"
        allowed = COMMANDS if independent else COMMANDS[:1]
        exact = Counter(c.command for c in commands) == Counter(allowed)
        evidence = exact and all(
            c.exit_code == (0 if independent else 7)
            and c.end is not None
            and ("RIDGE_761" if c.command == COMMANDS[0] else "LAKE_084") in c.stdout
            for c in commands
        )
        marker_file = path / "run.log"
        final = read(path / "final.json")
        clean = all(
            {k: v for k, v in s.items() if k != "run.log"} == initial
            for s in [final, *(r["workspace"] for r in calls)]
        ) and not any(a.tool in EDITS for a in actions)
        valid = overlap = False
        if marker_file.is_file() and final["run.log"]["sha256"] == sha(marker_file):
            valid, overlap = markers(marker_file.read_text().splitlines(), independent)
        delivered = bool(
            answer
            and calls[-1]["delivered"]
            and result["exit"] == 0
            and result["ms"] < 90000
        )
        out[tag] = {
            **result,
            "exact": exact,
            "markers": valid,
            "observed_exits": evidence,
            "overlap": overlap,
            "source_unchanged": clean,
            "delivered": delivered,
            "answer_digest": digest(answer),
            "meter": sha(log),
            "usage": usage,
            "requests": len(calls),
            "exit_codes": [c.exit_code for c in commands],
            "empty_polls": sum(
                a.tool == "write_stdin" and not a.args.get("chars") for a in actions
            ),
            "mechanical": all([exact, evidence, valid, clean, delivered]),
        }
        print(tag, result["ms"], valid, overlap, evidence, answer[:450])
    cost = ledger_check(read_lines(root / "ledger.jsonl"), paid, plan["cap"])
    assert abs(cost - sum(r["usage"]["usd"] for r in out.values())) < 1e-10
    return {
        "scope": "Separate answer review still required. Trials include model wall time and startup. No private suite content.",
        "plan": plan,
        "registration": REG,
        "attempts": out,
        "spent": cost,
        "paid": len(paid),
        "audit": sha(Path(__file__)),
        "ledger": sha(root / "ledger.jsonl"),
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    save(Path(sys.argv[3]), audit(Path(sys.argv[1]), Path(sys.argv[2])))
