"""Recheck a registered noisy-check trial from local CLI, meter and workspace evidence."""

import sys
from dataclasses import replace
from pathlib import Path

from action_trace import executions, load
from exercise_receipts import read
from exercises import save, sha
from meter import digest
from native_evidence import final_text, ledger_check
from preview_repair import (
    CAP,
    COMMAND,
    CONFIG,
    FILES,
    LIMITS,
    MODEL,
    ORDER,
    PROMPT,
    TICKET,
    grade,
    peer,
    preflight,
)
from response_rounds import matched
from score import calls_in_order, read_lines, tally
from session import regular_file


def archived_reads(root, cli):
    if cli != "orch":
        return None
    archived = {}
    reads = []
    for a in load(root, cli, 1, expand_artifacts=False):
        if a.tool == "exec_command" and a.result.get("kind") == "artifact":
            ref = a.result["artifact"]["artifact_ref"]
            data = regular_file(root / "meter/artifacts" / ref)
            if (
                sha(root / "meter/artifacts" / ref) != ref
                or len(data) != a.result["byte_size"]
            ):
                raise ValueError("stored output mismatch")
            archived[ref] = data
        elif a.tool == "artifact_read" and not a.error:
            value = a.result
            ref = a.args["artifact_ref"]
            start, stop = value["offset"], value["next_offset"]
            content = value["content"].encode()
            if (
                value["artifact_ref"] != ref
                or value["digest"] != ref
                or value["bytes_read"] != len(content)
                or not 0 <= start <= stop <= len(archived[ref])
                or archived[ref][start:stop] != content
            ):
                raise ValueError("invalid page")
            reads.append(
                {
                    "offset": start,
                    "bytes": len(content),
                    "search": bool(a.args.get("find")),
                    "contains_id": TICKET.encode() in content,
                }
            )
    return reads


def review(root, arm, seen):
    cli = peer(arm)
    m = root / "meter"
    log = m / "turn-1.jsonl"
    raw = calls_in_order(log)
    usage = tally(m, 1, MODEL, seen)
    if (
        usage["issues"]
        or usage["versions"] != [MODEL]
        or not 1 <= len(raw) <= LIMITS[0]
    ):
        raise ValueError("unreconciled usage")
    if (root / "turn-1/prompt.txt").read_text() != PROMPT or read(m / "turn-1.session")[
        "prompts"
    ] != [digest(PROMPT)]:
        raise ValueError("different task")
    initial, final, result = [
        read(root / (n + ".json")) for n in ("initial", "final", "result")
    ]
    if {n: v["sha256"] for n, v in initial.items()} != {
        n: digest(v) for n, v in FILES.items()
    }:
        raise ValueError("different input")
    if raw[0]["workspace"] != initial or raw[-1]["workspace"] != final:
        raise ValueError("unexpected boundary")
    source = regular_file(root / "logic.py").decode()
    if digest(source) != final["logic.py"]["sha256"]:
        raise ValueError("unbound submission")
    history = [r["workspace"] for r in raw] + [final]
    scope = all(
        t.keys() == initial.keys()
        and all(t[k] == initial[k] for k in FILES if k != "logic.py")
        and t["logic.py"].get("mode") == initial["logic.py"]["mode"]
        for t in history
    )
    actions = load(root, cli, 1)
    steps = []
    for _, r, batch in matched(raw, actions):
        if r["call_digests"] != [digest(a.provider_id) for a in batch]:
            raise ValueError("provider tool calls and native receipts differ")
        if (
            r["index"] < 1
            or r["http_status"] != 200
            or not r["current_prompt"]
            or r["usage"]["output_tokens"] > LIMITS[1]
            or type(r["progress"].get("failure_id")) is not bool
        ):
            raise ValueError("incomplete request")
        steps.extend(replace(a, start=r["index"], end=r["index"]) for a in batch)
    if [r["index"] for r in raw] != list(range(1, len(raw) + 1)):
        raise ValueError("missing request")
    checks = [
        c
        for c in executions(steps)
        if c.command.strip() == COMMAND and c.end is not None and not c.interactive
    ]
    failed = [
        c.start
        for c in checks
        if c.exit_code == 1
        and TICKET in c.stdout + c.stderr
        and all(t == initial for t in history[: c.end + 1])
    ]
    passed = [
        c.start
        for c in checks
        if c.exit_code == 0
        and not c.tool_error
        and c.complete_output
        and "PASS 513 partition checks" in c.stdout
        and all(t == final for t in history[c.start - 1 :])
        and final != initial
    ]
    answer = final_text(cli, regular_file(root / "turn-1/stdout.txt").decode())
    visible = [r["index"] for r in raw if r["progress"]["failure_id"]]
    delivered = bool(
        answer
        and result["exit"] == 0
        and raw[-1]["delivered"]
        and raw[-1]["status"] == "completed"
        and not raw[-1]["calls"]
    )
    return {
        "ms": result["ms"],
        "archive_pages": archived_reads(root, cli),
        "seconds_limit_met": 0 < result["ms"] <= 90000,
        "exit": result["exit"],
        "delivered": delivered,
        "target_and_guard": grade(source),
        "protected_snapshots": scope,
        "failure_before_edit": failed,
        "pass_after_edit": passed,
        "failure_id_in_tool_output_at": visible,
        "id_in_answer": TICKET in answer,
        "calls": [r["calls"] for r in raw],
        "ms_by_request": [r["ms"] for r in raw],
        "tokens": usage["observed"],
        "usd": usage["usd"],
        "meter": sha(log),
        "submission": sha(root / "final.json"),
        "answer": digest(answer),
    }, raw


def main():
    if not __debug__:
        raise RuntimeError("enable assertions")
    base = Path("live")
    path = Path("plan.json")
    plan = read(path)
    if (
        sys.argv[1] != sha(path)
        or tuple(plan["order"]) != ORDER
        or plan["config"] != sha(CONFIG)
        or plan["cap_usd"] != CAP
        or plan["model"] != MODEL
        or plan["limits"] != list(LIMITS)
    ):
        raise ValueError("changed registration")
    if {p.name for p in base.iterdir()} != set(ORDER) | {"ledger.jsonl"}:
        raise ValueError("client inventory")
    if any(sha(Path(__file__).with_name(n)) != h for n, h in plan["sources"].items()):
        raise ValueError("source drift")
    preflight()
    requests = []
    seen = set()
    rows = {}
    for arm in ORDER:
        rows[arm], calls = review(base / arm, arm, seen)
        requests.extend(calls)
    spent = ledger_check(read_lines(base / "ledger.jsonl"), requests, CAP)
    save(
        Path(sys.argv[2]),
        {
            "scope": "Single development observation per binary. Inspect answer semantics and action scope separately. No release score or speed inference.",
            "registration": sha(path),
            "plan": plan,
            "review": sha(Path(__file__)),
            "usd": spent,
            "requests": len(requests),
            "rows": rows,
        },
    )


if __name__ == "__main__":
    main()
