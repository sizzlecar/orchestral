"""Reconcile CLI process handoffs, retained snapshots, cache hits and final output."""

import argparse
import json
from pathlib import Path

from action_trace import load
from exercise_receipts import read
from exercises import sha
from meter import digest, quote
from native_evidence import ledger_check
from response_rounds import matched
from score import calls_in_order, read_lines

CORE = {
    "apply_patch",
    "exec_command",
    "file_edit",
    "file_read",
    "file_search",
    "file_write",
    "session_read",
    "text_search",
}
ALL = CORE | {"artifact_read", "write_stdin"}


def grade(case, actual, visible):
    pipe = case in ("pipe", "both")
    large = case in ("archive", "both")
    expected = ["exec_command"] + ["artifact_read"] * large + ["write_stdin"] * pipe
    token = digest("handoff-v1-" + case)[:12]
    if not actual or any(a.error is not False for a in actual):
        return "sequence"
    first = actual[0]
    if (
        first.args.get("cmd") != "python3 -B task.py"
        or (first.args.get("session", {}).get("kind") != ("pipe" if pipe else None))
        or large
        and first.args.get("max_output_tokens") != 512
    ):
        return "launch"
    if [a.tool for a in actual] != expected:
        return "sequence"
    receipt = "receipt=" + token
    if receipt not in first.result.get("stdout", ""):
        return "command_output"
    if large:
        page = actual[1]
        entry = visible[0].result
        ref = entry.get("artifact", {}).get("artifact_ref")
        if (
            entry.get("kind") != "artifact"
            or not ref
            or page.args.get("artifact_ref") != ref
            or receipt in entry["summary"]
            or receipt not in visible[1].result.get("content", "")
            or page.start <= first.start
        ):
            return "archive"
    elif receipt not in visible[0].result.get("stdout", ""):
        return "preview"
    end = actual[-1] if pipe else first
    if pipe and (
        first.result.get("alive") is not True
        or not first.result.get("session_id")
        or end.args.get("session_id") != first.result["session_id"]
        or end.args.get("chars") != "commit\n"
        or end.result.get("stdout", "").strip() != "accepted"
        or end.start <= actual[-2].start
    ):
        return "input"
    if end.result.get("exit_code") != 0 or end.result.get("alive"):
        return "exit"
    return "ok"


def evaluate(folder, case, arm, entries):
    result = read(folder / "result.json")
    actions = load(folder, "orch", 1)
    visible = load(folder, "orch", 1, expand_artifacts=False)
    reason = grade(case, actions, visible)
    offered = CORE if arm == "dynamic" else ALL
    for _, r, batch in matched(entries, actions):
        if [digest(a.provider_id) for a in batch] != r["call_digests"]:
            raise ValueError("unmatched call identity")
        if (
            set(r["progress"]) != offered
            or len(r["progress"]) != len(offered)
            or not set(r["calls"]) <= offered
        ):
            raise ValueError("unexpected tool availability")
        if batch and arm == "dynamic" and batch[0].tool == "exec_command":
            if visible[0].result.get("kind") == "artifact":
                offered = ALL
            elif batch[0].result.get("alive"):
                offered = CORE | {"write_stdin"}
    if (
        result["starts"] != "start\n"
        or not result["source_same"]
        or result["exit"] != 0
    ):
        reason = "execution"
    text = (folder / "turn-1/stdout.txt").read_text().strip()
    if reason == "ok" and (
        text != digest("handoff-v1-" + case)[:12] or not entries[-1]["delivered"]
    ):
        reason = "delivery"
    # Keep the registered verdict. For diagnosis only, check if the work
    # still finished after a redundant empty wait on the very same process.
    extra = [
        i
        for i, a in enumerate(actions)
        if i > 0
        and a.tool == "write_stdin"
        and not a.args.get("chars")
        and a.error is False
        and a.args.get("session_id") == actions[0].result.get("session_id")
        and a.result.get("alive") is True
        and not a.result.get("stdout")
        and not a.result.get("stderr")
    ]
    delivered = reason == "ok" or (
        reason == "sequence"
        and bool(extra)
        and text == digest("handoff-v1-" + case)[:12]
        and entries[-1]["delivered"]
        and grade(
            case,
            [a for i, a in enumerate(actions) if i not in extra],
            [a for i, a in enumerate(visible) if i not in extra],
        )
        == "ok"
    )
    return {
        "verdict": reason,
        "completed_including_empty_wait": delivered,
        "redundant_wait_ms": [actions[i].result.get("output_wait_ms") for i in extra],
        "answer_exact": text == digest("handoff-v1-" + case)[:12],
        "launch_budget": actions[0].args.get("max_output_tokens") if actions else None,
        "inline_stdout_bytes": len(visible[0].result.get("stdout", "").encode())
        if visible
        else None,
        "input_budgets": [
            a.args.get("max_output_tokens") for a in actions if a.tool == "write_stdin"
        ],
        "empty_polls": sum(
            a.tool == "write_stdin" and not a.args.get("chars") for a in actions
        ),
        "elapsed_ms": result["elapsed_ms"],
        "starts": result["starts"].count("start\n"),
        "result": sha(folder / "result.json"),
        "journal": sha(next((folder / "turn-1/sessions").rglob("session-*.json"))),
    }


def review(root):
    plan = read(root / "live/plan.json")
    seen = set()
    records = []
    checks = read(root / "smoke/plan.json")
    if (
        set(plan["order"]) != {"exit", "pipe", "archive", "both"}
        or checks["case"] != "both"
    ):
        raise ValueError("incomplete panel")
    if any(plan[k] != checks[k] for k in ("driver", "model", "config")):
        raise ValueError("smoke drift")
    schedule = [("live", case, order) for case, order in plan["order"].items()]
    schedule.append(("smoke", "both", [[i, "revised"] for i in range(1, 6)]))
    for phase, case, order in schedule:
        charges = []
        variants = ("dynamic", "fixed") if phase == "live" else ("revised",)
        if sorted(order) != [[i, a] for i in range(1, 6) for a in variants]:
            raise ValueError("incomplete plan")
        for rep, arm in order:
            d = root / phase / case / f"{rep}-{arm}"
            log = d / "meter/turn-1.jsonl"
            rows = calls_in_order(log)
            if not rows:
                if d.exists():
                    raise ValueError("unaccounted attempt")
                records.append(
                    {"case": case, "rep": rep, "arm": arm, "verdict": "missing"}
                )
                continue
            if (
                [r["index"] for r in rows] != list(range(1, len(rows) + 1))
                or not 1 <= len(rows) <= 6
                or read_lines(log.with_suffix(".starts"))
                != [{"index": i, "id": r["id"]} for i, r in enumerate(rows, 1)]
            ):
                raise ValueError("missing or duplicate starts")
            if (d / "turn-1/prompt.txt").read_text() != plan["prompts"][case]:
                raise ValueError("prompt drift")
            for r in rows:
                if (
                    r["model"] != plan["model"]
                    or r["status"] != "completed"
                    or not r["current_prompt"]
                    or r["usage"]["output_tokens"] > 1024
                    or quote(r["model"], r["usage"]) != r["estimated_usd"]
                ):
                    raise ValueError("invalid charge")
                for k in ("id", "provider_request_id", "response_id"):
                    if not r[k] or r[k] in seen:
                        raise ValueError("duplicate or unknown charge")
                    seen.add(r[k])
            charges.extend(rows)
            verdict = (
                evaluate(d, case, arm, rows)
                if (d / "result.json").is_file()
                else {"verdict": "no_result"}
            )
            records.append(
                dict(
                    case=case,
                    rep=rep,
                    arm=arm,
                    **verdict,
                    log=sha(log),
                    calls=[r["calls"] for r in rows],
                    tools=[len(r["progress"]) for r in rows],
                    input=[r["usage"]["input_tokens"] for r in rows],
                    cached=[
                        r["usage"]["input_tokens_details"]["cached_tokens"]
                        for r in rows
                    ],
                    output=[r["usage"]["output_tokens"] for r in rows],
                    usd=sum(r["estimated_usd"] for r in rows),
                )
            )
        ledger_check(read_lines(root / phase / case / "ledger"), charges, 0.12)
    return [{"plan": plan, "smoke": checks, "reviewer": sha(Path(__file__))}, *records]


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("root", type=Path)
    p.add_argument("output", type=Path)
    args = p.parse_args()
    args.output.write_text(
        "".join(json.dumps(r, separators=(",", ":")) + "\n" for r in review(args.root))
    )
