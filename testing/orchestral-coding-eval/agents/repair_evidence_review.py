"""Offline review. Separate the registered grades from post-hoc source observations."""

import hashlib
import json
import sys
from pathlib import Path

from action_trace import load
from exercise_receipts import read
from exercises import sha
from remaining_cases import ALL_CASES
from repair_evidence_cases import CASES, register
from response_rounds import matched
from short_repair_audit import audit, calls_in_order, pending_request

PLAN = "8697d332dd66f40fa2db3fa226974fbd22a6df929f7e7bc5159327aa19fdf83d"


def fragments(value):
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for v in value.values():
            yield from fragments(v)
    elif isinstance(value, list):
        for v in value:
            yield from fragments(v)


def observation(action):
    result = action.result
    if action.tool == "text_search":
        return list(fragments(result.get("matches", [])))
    if action.tool in ("read", "file_read"):
        return list(fragments(result.get("content", result.get("output"))))
    if action.tool in ("exec_command", "bash", "grep"):
        return [result.get("stdout") or result.get("output") or ""]
    return []


def evidence(batches, case):
    # These statements are in the public, immutable source, not the hidden tests.
    # Use literal lines, excluding braces and diagnostics, not file names or calls.
    definition = CASES[case][1]
    statements = [
        s.strip() for s in definition.splitlines() if s.strip() not in ("", "}")
    ]
    signature, old = CASES[case][2:4]
    caller = body = reread = None
    for i, actions in batches:
        text = "\n".join(part for a in actions for part in observation(a))
        if caller is None and signature in text and old in text:
            caller = i
        if (
            body is not None
            and reread is None
            and any(
                a.tool in ("read", "file_read")
                and all(s in "\n".join(observation(a)) for s in statements)
                for a in actions
            )
        ):
            reread = i
        if body is None and all(s in text for s in statements):
            body = i
    return {"caller": caller, "definition": body, "later_full_read": reread}


def review(root):
    register(ALL_CASES)
    result = audit(root, PLAN, set())
    # The original predicate only recognized RemoteDisconnected. This run
    # also lost a request before TLS returned a response. Preserve the missing
    # grade and exposure, and explicitly bind the post-run accounting revision.
    offline = {
        "short_repair_audit.py": "69ec3c87e4c6c54d3298dbbf30fc6570f67b6f344e113384e39cd380551d9955",
        # Import ordering was normalized after launch. The registration still
        # binds the live driver at commit 664b681.
        "repair_evidence_run.py": "400837a5cd31c58ff2936641191ec46436f1bfc96d07ac831bc4b9d44b47a935",
    }
    result["post_run_sources"] = offline
    for name, expected in result["plan"]["sources"].items():
        expected = offline.get(name, expected)
        if sha(Path(__file__).with_name(name)) != expected:
            raise ValueError("audit dependency changed: " + name)
    continuation = root / "continue.json"
    if (
        sha(continuation)
        != "a5a8b52db5c1df508f2918a1e50b0061bd264c3af324cc4f19a741ba387a95a3"
    ):
        raise ValueError("changed continuation")
    extra = read(continuation)
    order = result["plan"]["orders"][extra["case"]]
    count = len(order) - len(extra["labels"])
    if count <= 0 or order[count:] != extra["labels"] or extra["registration"] != PLAN:
        raise ValueError("continuation is not an untouched suffix")
    ledger = (
        (root / "live" / extra["case"] / "ledger.jsonl")
        .read_bytes()
        .splitlines(keepends=True)
    )
    h = hashlib.sha256()
    for line in ledger:
        h.update(line)
        if h.hexdigest() == extra["ledger"]:
            break
    else:
        raise ValueError("ledger prefix mismatch")
    result["continuation"] = extra
    known = {"input_tokens": 0, "output_tokens": 0, "requests": 0}
    for row in result["trials"]:
        case, arm = row["case"], row["arm"]
        peer = arm if arm in ("pi", "opencode") else "orch"
        folder = root / "live" / case / f"{row['rep']}-{arm}"
        raw = [
            r
            for r in calls_in_order(folder / "meter/turn-1.jsonl")
            if not pending_request(r)
        ]
        for call in raw:
            if "reserved_usd" in call:
                known["requests"] += 1
                for field in ("input_tokens", "output_tokens"):
                    known[field] += call["usage"][field]
        actions = load(folder, peer, 1)
        batches = [(r["index"], batch) for _, r, batch in matched(raw, actions)]
        row["observations"] = evidence(batches, case)
    for arm, t in result["totals"].items():
        rows = [r for r in result["trials"] if r["arm"] == arm]
        t.pop("other_primary")
        t["transfer_primary"] = sum(
            r["primary"] for r in rows if r["case"] != "inventory"
        )
        t["initial_both"] = sum(
            r["observations"]["caller"] == r["observations"]["definition"] == 1
            for r in rows
        )
        t["later_full_read"] = sum(
            r["observations"]["later_full_read"] is not None for r in rows
        )
        t["p50_ms"] = sorted(r["ms"] for r in rows)[(len(rows) - 1) // 2]
    result["known_usage"] = known
    result["notes"] = (
        "Post-hoc observations search public caller lines and all non-brace definition lines in one response batch. Later dedicated reads exclude shell commands and same-batch reads. Timing is descriptive only."
    )
    return result


if __name__ == "__main__":
    report = review(Path(sys.argv[1]))
    trials = report.pop("trials")
    for entry in [report, *trials]:
        print(json.dumps(entry, ensure_ascii=False, separators=(",", ":")))
