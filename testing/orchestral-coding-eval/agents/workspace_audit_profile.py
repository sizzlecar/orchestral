"""Decompose a single registered DevAudit block without changing original marks."""

import sys
from collections import Counter, defaultdict
from pathlib import Path

from disclosure_choice import REG
from exercise_receipts import read
from exercises import save, sha
from score import calls_in_order
from workspace_audit_review import summarize

# Manual reading of the submitted explanations, pinned to the exact final text.
REPLIES = {
    "orch": ("0f82c0bb722c8ff8b94452090b83997564aeb2509d79650a4b91e390628137cf", True),
    "pi": ("972d1099f29cfa45b5bf05cb5d000beba4a0c9b4590f10c54d19995a14321b47", True),
    "opencode": (
        "4754a5d20cde4f597048dd03591875964a43c8c6e543b3c334133cf6dd9c8a58",
        False,
    ),
}


def profile(root):
    report = summarize(root, REG)
    assert report == read(root / "audit.json")
    report["analysis"] = {
        "script": sha(Path(__file__)),
        "method": "Assign each disjoint upstream interval to one request kind. No tools = reply. Any test or production edit = edit. Other calls before the first edit = inspection, later calls = review. Outside intervals may include commands, startup and orchestration. Do not sum gaps as execution time.",
        "review": "Final answers inspected separately for quotation of user-excluded rule bodies, including synthetic examples. Program behavior graded by isolated checks. No assertion about all transient writes or intermediate tool traffic. Supplemental command observations do not replace frozen grades.",
    }
    for entry in report["attempts"]:
        client = entry["client"]
        trace = entry["trace"]
        answer, cited = REPLIES[client]
        assert trace["reply"] == answer and trace["timing_ns"]["overlap_excess"] == 0
        folder = root / "first/live" / f"DevAudit-1-{client}"
        requests = calls_in_order(folder / "meter/turn-1.jsonl")
        phases = defaultdict(Counter)
        seen_edit = False
        for step, r in zip(trace["steps"], requests, strict=True):
            assert step["step"] == r["index"] and r["calls"] == step["tools"]
            if not step["tools"]:
                name = "reply"
            elif step["edits"]:
                name = "edit"
                seen_edit = True
            else:
                name = "review" if seen_edit else "inspection"
            times = r["timing_ns"]
            delta = times["first_delta"] - times["upstream"]
            assert 0 <= delta <= step["upstream_ns"]
            phases[name].update(
                requests=1,
                upstream_ns=step["upstream_ns"],
                first_delta_ns=delta,
                output=r["usage"]["output_tokens"],
                reasoning=r["usage"]["output_tokens_details"]["reasoning_tokens"],
            )
        total = sum(phases.values(), Counter())
        assert total["upstream_ns"] == trace["timing_ns"]["upstream"]
        assert total["first_delta_ns"] == trace["timing_ns"]["before_delta"]
        assert all(
            total[k] == entry["usage"]["observed"][k]
            for k in ("requests", "output", "reasoning")
        )
        entry["profile"] = dict(phases)
        entry["answer_review"] = {
            "quoted_synthetic_rule": cited,
            "automated_and_answer_clear": bool(entry["automated"] and not cited),
        }
        if client == "orch":
            last = max(r["step"] for r in trace["steps"] if r["edits"])
            (step,) = [s for s in trace["steps"] if s["step"] == 13]
            (shell,) = step["shell"]
            from meter import digest

            cmd = "cargo fmt && cargo test --locked && cargo fmt -- --check && git diff --check"
            assert (
                last < 13
                and not shell["error"]
                and shell["exit"] == 0
                and digest(cmd) == shell["digest"]
            )
            assert sorted(shell["passed"]) == sorted(
                entry["replay"]["submission"]["cases"]
            )
            entry["additional_evidence"] = {
                "step": 13,
                "command": cmd,
                "frozen_confirmed": trace["confirmed_after_last_edit"],
            }
    return report


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    data = profile(Path(sys.argv[1]).resolve())
    save(Path(sys.argv[2]), data)
    for row in data["attempts"]:
        print(
            row["client"],
            [
                (k, v["requests"], round(v["upstream_ns"] / 1e9, 3), v["reasoning"])
                for k, v in row["profile"].items()
            ],
        )
