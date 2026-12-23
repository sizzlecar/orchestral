"""Rebind anonymous follow-up observations to archived public planning attempts."""

import argparse
from collections import Counter
from pathlib import Path

from d_packets import packets, reconcile
from d_review_findings import span
from exercise_receipts import read
from exercises import CLIENTS, limits, practice, save, sha
from native_evidence import final_text
from public_replay import schedule
from score import calls_in_order, check_turn, tally

DETAILS = {
    "D03": {
        "exact",
        "equality_in_policy",
        "general_boundary",
        "exhausted",
        "unspecified",
    },
    "D04": {"output_record", "reason_fragment", "invocation_and_states", "states_only"},
}


def evidence(packet, note, delivered):
    task = packet["task"]
    if task != note["task"] or len(packet["turns"]) != 2:
        raise ValueError("wrong planning packet")
    first, second = packet["turns"]
    if (
        not first["answer"]
        or bool(second["answer"]) != delivered
        or any(
            turn.get(k)
            for turn in (first, second)
            for k in (
                "timeout",
                "output_limit",
                "violations",
                "review",
                "workspace_events",
                "edit_observations",
                "changed_paths",
                "cumulative_delta",
                "evidence_issue",
            )
        )
    ):
        raise ValueError("unexpected delivery or workspace record")
    core = note["core"]
    if not delivered:
        if (core, note["detail"], note["core_lines"], note["detail_lines"]) != (
            "no_answer",
            "no_answer",
            [],
            [],
        ):
            raise ValueError("cannot cite absent answer")
        return
    if (
        core != "present"
        and (task != "D04" or core != "unclear_success_exit")
        or note["detail"] not in DETAILS[task]
    ):
        raise ValueError("unknown evidence category")
    for key in ("core_lines", "detail_lines"):
        if not isinstance(note[key], list) or not note[key]:
            raise ValueError("missing evidence")
        for where in note[key]:
            span(second["answer"].splitlines(), where)


def output_trace(calls, limit, delivered):
    if not calls or not calls[0]["current_prompt"] or not calls[0]["continuity"]:
        raise ValueError("unlinked opening request")
    trace = []
    for i, row in enumerate(calls, 1):
        usage = row["usage"]
        output = usage["output_tokens"]
        reasoning = usage["output_tokens_details"]["reasoning_tokens"]
        if (
            row["index"] != i
            or type(reasoning) is not int
            or not 0 <= reasoning <= output <= limit
            or row["status"] not in {"completed", "incomplete"}
            or row.get("disconnected")
            or row.get("rejected")
        ):
            raise ValueError("invalid model record")
        trace.append(
            {
                "status": row["status"],
                "output": output,
                "reasoning": reasoning,
                "tool_calls": len(row["calls"]),
                "delivered": row["delivered"],
                "at_limit_incomplete": row["status"] == "incomplete"
                and output == limit,
            }
        )
    if trace[-1]["delivered"] is not delivered:
        raise ValueError("delivery mismatch")
    return trace


def summarize(rows, task, client):
    group = [r for r in rows if r["order"][0] == task and r["order"][2] == client]
    if sorted(r["order"][1] for r in group) != list(range(1, 6)):
        raise ValueError("incomplete planning rotation")
    return {
        "delivered": sum(r["delivered"] for r in group),
        "core": Counter(r["core"] for r in group),
        "detail": Counter(r["detail"] for r in group),
        "terminal_incomplete_at_limit": sum(
            r["calls"][-1]["at_limit_incomplete"] for r in group
        ),
        "delivered_after_incomplete_at_limit": sum(
            r["delivered"] and any(c["at_limit_incomplete"] for c in r["calls"][:-1])
            for r in group
        ),
    }


def collect(root, registration, continuation, collection, archive, first):
    notes = read(first)
    if notes["tasks_sha256"] != sha(practice.HERE / "tasks.json"):
        raise ValueError("changed task criteria")
    pending = dict(notes["notes"])
    bindings = {}
    for _, digest, packet, source in reconcile(
        packets(root, registration, continuation, collection), archive
    ):
        if packet["task"] not in DETAILS:
            continue
        note = pending.pop(digest)
        evidence(packet, note, source["delivered"])
        bindings[source["key"]] = (
            digest,
            note,
            source["delivered"],
            packet["turns"][1]["answer"],
        )
    if pending or len(bindings) != 30:
        raise ValueError("unexpected planning notes")
    model = read(root / "plan.json")["campaign"]["model"]
    results = []
    seen = set()
    for task in DETAILS:
        cap = limits(practice.TASKS[task])
        for order, folder, result in schedule(root, registration, continuation, task):
            digest, note, delivered, answer = bindings.pop("-".join(map(str, order)))
            meter = folder / "meter"
            usage = tally(meter, 2, model, seen)
            if usage != result["usage"] or usage["issues"]:
                raise ValueError("changed attempt usage")
            path = meter / "turn-2.jsonl"
            calls = calls_in_order(path)
            paid = check_turn(read(path.with_suffix(".cleanup")), calls, [], cap, model)
            text = final_text(order[2], (folder / "turn-2/stdout.txt").read_text())
            if calls != paid or (text or None) != (answer or None):
                raise ValueError("unexpected rejected call or hidden native answer")
            results.append(
                {
                    "order": order,
                    "packet": digest,
                    "meter": sha(path),
                    "core": note["core"],
                    "detail": note["detail"],
                    "delivered": delivered,
                    "characters": len(text or ""),
                    "limit": cap[2],
                    "calls": output_trace(calls, cap[2], delivered),
                }
            )
    return {
        "scope": "Single anonymous inspection of two aspects of second answers only. No task scores or independent sign-off. Counts reflect native final text, not all streamed fragments.",
        "collector": sha(Path(__file__)),
        "collection": sha(collection),
        "notes": sha(first),
        "summary": {t: {c: summarize(results, t, c) for c in CLIENTS} for t in DETAILS},
        "attempts": results,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for field in (
        "root",
        "registration",
        "continuation",
        "collection",
        "archive",
        "first",
        "output",
    ):
        parser.add_argument(field, type=Path)
    args = parser.parse_args()
    if args.output.exists():
        parser.error("new output required")
    save(
        args.output,
        collect(
            args.root,
            args.registration,
            args.continuation,
            args.collection,
            args.archive,
            args.first,
        ),
    )
