"""Audit native resumed reads. The first (scripted) turn has no billable usage."""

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


def answer_shape(text, expected):
    lines = text.strip().splitlines()
    if not lines:
        return "empty"
    if lines == expected:
        return "exact"
    if lines == ["```text", *expected, "```"]:
        return "fenced"
    return "missing_lines" if not set(expected).issubset(lines) else "other"


def reconcile(meter, model, seen):
    log = meter / "turn-2.jsonl"
    entries = calls_in_order(log)
    rows = [r for r in entries if "reserved_usd" in r]
    if (
        not 1 <= len(rows) <= 6
        or read_lines(log.with_suffix(".starts"))
        != [{"id": r["id"], "index": r["index"]} for r in rows]
        or [r["index"] for r in entries] != list(range(1, len(entries) + 1))
    ):
        raise ValueError("unreconciled starts")
    interruption = entries[-1].get("rejected")
    if entries != rows and not (
        len(rows) == 6 and entries[:-1] == rows and interruption == "request cap"
    ):
        raise ValueError("invalid rejection")
    pending = 0
    ledger = read_lines(meter / "live")
    if interruption == "RemoteDisconnected":
        disconnected = rows.pop()
        pending = disconnected["reserved_usd"]
        if (
            ledger.pop()
            != {"phase": "reserve", "id": disconnected["id"], "usd": pending}
            or not pending > 0
            or disconnected["id"] in seen
            or disconnected["requested_model"] != model
            or "usage" in disconnected
        ):
            raise ValueError("invalid open reservation")
        seen.add(disconnected["id"])
    for r in rows:
        if (
            not r["current_prompt"]
            or not r["continuity"]
            or r["status"] != "completed"
            or r["model"] != model
            or r["usage"]["output_tokens"] > 1024
            or quote(model, r["usage"]) != r["estimated_usd"]
        ):
            raise ValueError("unreconciled live call")
        for key in ("id", "response_id", "provider_request_id"):
            if not r[key] or r[key] in seen:
                raise ValueError("unidentified or duplicate charge")
            seen.add(r[key])
    total = ledger_check(ledger, rows, 0.08)
    if total + pending > 0.08:
        raise ValueError("over budget")
    return rows, {
        "interruption": interruption,
        "pending_usd": pending,
        "calls": [r["calls"] for r in rows],
        "input": sum(r["usage"]["input_tokens"] for r in rows),
        "cached": sum(
            r["usage"]["input_tokens_details"]["cached_tokens"] for r in rows
        ),
        "output": sum(r["usage"]["output_tokens"] for r in rows),
        "usd": total,
        "log": sha(log),
    }


def check(folder, pages, arm, model, seen):
    offset, budget = {6: (33, 1024), 8: (61, 1280)}[pages]
    meter = folder / "meter"
    rows, charges = reconcile(meter, model, seen)
    if not (folder / "result.json").exists():
        if "timed out after 90 seconds" not in folder.with_suffix(".log").read_text():
            raise ValueError("missing result")
        return {
            **charges,
            "interruption": "timeout",
            "first_read": None,
            "matching_read": None,
            "answer": "unverified",
            "pass": False,
        }
    session = [read(meter / f"turn-{i}.session") for i in (1, 2)]
    prompts = [digest((folder / f"turn-{i}/prompt.txt").read_text()) for i in (1, 2)]
    if (
        session[0]["session"] != session[1]["session"]
        or session[0]["workspace_sha256"] != session[1]["workspace_sha256"]
        or session[0]["prompts"] != prompts[:1]
        or session[1]["prompts"] != prompts
        or session[0]["compactions"] != 0
        or session[1]["compactions"] < 1
    ):
        raise ValueError("unconfirmed restart or compaction")
    seed = load(folder, "orch", 1, expand_artifacts=False)
    if [a.tool for a in seed] != ["text_search"] + ["artifact_read"] * pages + [
        "file_read"
    ] * 2 or any(a.error is not False for a in seed):
        raise ValueError("incomplete setup")
    ref = seed[0].result["artifact"]["artifact_ref"]
    for i, a in enumerate(seed[1 : 1 + pages]):
        r = a.result
        if (
            r["artifact_ref"] != ref
            or r["offset"] != 600 * i
            or r["next_offset"] != 600 * (i + 1)
            or r["complete"]
        ):
            raise ValueError("page discontinuity")
    prior = seed[-1].result
    if (
        prior["path"] != "manual.md"
        or prior["start_line"] != offset - 8
        or prior["next_offset"] != offset
        or prior["eof"]
    ):
        raise ValueError("wrong prior range")
    actions = load(folder, "orch", 2)
    (journal,) = (folder / "turn-2/sessions").rglob("session-*.json")
    record = next(
        row["payload"]
        for row in read(journal)
        if row["payload"]["type"] == "compaction_committed"
    )
    summary = record["summary"]["content"][0]["text"]
    requests = read(folder / "inputs-2.json")
    first = requests[0]
    if (
        record["source"] != {"first_session_seq": 1, "last_session_seq": pages + 4}
        or record["version"] != {"old": "8", "fixed": "9"}[arm]
        or record["strategy"] != "deterministic-extractive"
        or len(summary) > budget
        or not any(summary in item.get("content", "") for item in first)
        or any(item.get("type") == "function_call_output" for item in first)
    ):
        raise ValueError("missing summary in first request")
    receipts = json.loads(summary.split("\n\n")[1])
    cursor = any(
        r.get("path") == prior["path"]
        and r.get("workspace") == prior["workspace"]
        and r.get("revision") == prior["revision"]
        and r.get("next_offset") == offset
        and r.get("ranges") == [[offset - 8, offset - 1]]
        for r in receipts["file_inspections_v1"]
    )
    pages_kept = (
        f'"artifact_ref":"{ref}","complete":false,"next_offset":{600 * pages}'
        in summary
    )
    list(matched(rows, actions))
    expected = [digest(str(i))[:16] for i in range(offset, offset + 8)]

    def correct(a):
        return (
            a.tool == "file_read"
            and a.error is False
            and a.result.get("path") == prior["path"]
            and a.result.get("workspace") == prior["workspace"]
            and a.result.get("revision") == prior["revision"]
            and a.result.get("start_line") == offset
            and a.result.get("next_offset") == offset + 8
            and a.result["content"].splitlines() == expected
        )

    result = read(folder / "result.json")
    text = (folder / "turn-2/stdout.txt").read_text()
    shape = answer_shape(text, expected)
    if text:
        last = read(journal)[-1]["payload"]
        if (
            last["type"] != "run_output_committed"
            or last["message"]["content"][0]["text"].strip() != text.strip()
        ):
            raise ValueError("stdout differs from committed answer")
        content = last["message"]["content"]
        messages = [
            item
            for part in content
            if part.get("namespace") == "openai-compatible/responses-output/v1"
            for item in part["value"]
            if item.get("type") == "message"
        ]
        if (
            len(messages) != 1
            or messages[0]["status"] != "completed"
            or [
                item["text"]
                for item in messages[0]["content"]
                if item["type"] == "output_text"
            ]
            != [content[0]["text"]]
        ):
            raise ValueError("native answer differs from committed text")
    found = any(map(correct, actions))
    wire = "\n".join(expected) + "\n"
    outputs = [
        item["output"]
        for item in requests[-1]
        if item.get("type") == "function_call_output"
    ]
    visible = any(wire in output for output in outputs)
    if text and not visible:
        raise ValueError("final request missing source")
    return {
        **charges,
        "native_answer_verified": bool(text),
        "previous_and_current": cursor
        and any(summary in item.get("content", "") for item in requests[-1])
        and any(
            f'"start_line":{offset},' in output
            and f'"end_line":{offset + 7},' in output
            and wire in output
            for output in outputs
        ),
        "wire_visible": visible,
        "wire_fenced": any("```text\n" + wire + "```" in output for output in outputs),
        "cursor": cursor,
        "artifact_cursor": pages_kept,
        "summary_chars": len(summary),
        "compactions": session[1]["compactions"],
        "first_read": bool(actions and correct(actions[0])),
        "matching_read": found,
        "answer": shape,
        "pass": result == {"exit": 0, "stable": True}
        and not charges["interruption"]
        and found
        and shape == "exact"
        and bool(rows[-1]["delivered"]),
        "journal": sha(journal),
    }


def review(root):
    plan = read(root / "plan.json")
    expected = {f"{rep}-{arm}" for rep in range(1, 6) for arm in ("old", "fixed")}
    if set(plan["schedule"]) != {"6", "8"} or any(
        sorted(order) != sorted(expected) for order in plan["schedule"].values()
    ):
        raise ValueError("incomplete schedule")
    rows = []
    seen = set()
    for pages, order in plan["schedule"].items():
        for label in order:
            rep, arm = label.split("-")
            row = check(root / pages / label, int(pages), arm, plan["model"], seen)
            rows.append({"pages": int(pages), "rep": int(rep), "arm": arm, **row})
    return {"plan": plan, "reviewer": sha(Path(__file__)), "rows": rows}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    result = review(args.root)
    records = result.pop("rows")
    args.output.write_text(
        "".join(json.dumps(r, separators=(",", ":")) + "\n" for r in [result, *records])
    )
