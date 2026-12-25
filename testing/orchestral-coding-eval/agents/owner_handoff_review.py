"""Independently verify final bytes, native sessions, commands and billing."""

import sys
from pathlib import Path

from action_trace import EDITS, executions, load
from exercises import save, sha
from meter import digest
from native_evidence import final_text, ledger_check
from owner_handoff import MODEL, ORDER, PLAN, PROMPTS, TIMEOUT, files, read, register
from response_rounds import matched
from score import calls_in_order, read_lines, tally, turn_delivered
from workspace_trace import events


def expected(start):
    before = "cedar\tcanary\tstaff-7652\t2\t1850\n"
    assert start.count(before) == 1
    return start.replace(before, "cedar\tcanary\tstaff-7652\t4\t1850\n")


def audit(reg):
    spec = read(PLAN)
    assert reg == sha(PLAN) and spec == register()
    seen = set()
    paid = []
    rows = []
    for arm in ORDER:
        folder = Path("jobs") / arm
        meter = folder / "meter"
        meta = read(meter / "manifest.json")
        assert (
            meta["binary"] == spec["client"][arm]
            and meta["model"] == MODEL
            and meta["reasoning"] == spec["effort"]
        )
        turns = read(folder / "turns.json")
        assert 1 <= len(turns) <= 2
        usage = tally(meter, len(turns), MODEL, seen)
        assert not usage["issues"] and usage["versions"] == [MODEL]
        details = []
        for i, t in enumerate(turns, 1):
            logs = folder / f"turn-{i}"
            initial = read(logs / "initial.json")
            final = read(logs / "final.json")
            assert (logs / "prompt.txt").read_text() == PROMPTS[i - 1]
            assert {k: v["sha256"] for k, v in initial.items()} == spec["initial"][
                i - 1
            ]
            goal = files(i)["routes.tsv"]
            if i == 2:
                goal = expected(goal)
            target = {
                **initial,
                "routes.tsv": {**initial["routes.tsv"], "sha256": digest(goal)},
            }
            if "sha256" in final.get("routes.tsv", {}):
                assert sha(logs / "routes.tsv") == final["routes.tsv"]["sha256"]
            log = meter / f"turn-{i}.jsonl"
            calls = calls_in_order(log)
            forwarded = [r for r in calls if "reserved_usd" in r]
            paid.extend(forwarded)
            assert 0 < len(forwarded) <= spec["limits"][0] and all(
                r["usage"]["output_tokens"] <= spec["limits"][1] for r in forwarded
            )
            actions = load(folder, arm, i)
            batches = [r["calls"] for _, r, _ in matched(calls, actions)]
            cmd = executions(actions)
            edits = [a.end for a in actions if a.tool in EDITS]
            checks = [
                c
                for c in cmd
                if "python3 verify.py" in c.command
                and c.exit_code == 0
                and "verified 1400 routes" in c.stdout.splitlines()
                and c.start > max(edits, default=-1)
            ]
            answer = final_text(arm, (logs / "stdout.txt").read_text())
            details.append(
                {
                    **t,
                    "delivery": turn_delivered(arm, t, calls, logs, TIMEOUT),
                    "exact": final == target,
                    "workspace_events": len(events(meter, i)),
                    "edit_tools": len(edits),
                    "commands": [
                        {
                            "sha": digest(c.command),
                            "exit": c.exit_code,
                            "verification": c in checks,
                        }
                        for c in cmd
                    ],
                    "calls": batches,
                    "requests": len(forwarded),
                    "request_ms": sum(r["ms"] for r in forwarded),
                    "session": sha(meter / f"turn-{i}.session"),
                    "log": sha(log),
                    "final": sha(logs / "final.json"),
                    "answer": digest(answer),
                }
            )
        rows.append(
            {
                "client": arm,
                "turns": details,
                "ms": sum(t["elapsed_ms"] for t in turns),
                "usage": usage,
                "checks_ok": len(details) == 2
                and all(t["delivery"] and t["exact"] for t in details)
                and not details[0]["workspace_events"]
                and not details[0]["edit_tools"]
                and any(c["verification"] for c in details[1]["commands"]),
            }
        )
    ledger = Path("ledger.jsonl")
    total = ledger_check(read_lines(ledger), paid, spec["cap"])
    assert (
        len(paid) <= spec["max_requests"]
        and abs(sum(row["usage"]["usd"] for row in rows) - total) < 1e-10
    )
    return {
        "spec": spec,
        "registration": reg,
        "rows": rows,
        "requests": len(paid),
        "usd": total,
        "ledger": sha(ledger),
        "rates": paid[0]["rates"],
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    save(Path(sys.argv[2]), audit(sys.argv[1]))
