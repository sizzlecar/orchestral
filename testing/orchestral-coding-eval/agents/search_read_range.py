"""Isolate optional file_read ranges on four archived caller searches. No execution."""

import argparse
import copy
import hashlib
import json
from pathlib import Path

import poll_choice as probe
from action_trace import EDITS, load
from coverage_windows import BASE, original
from final_choice import exchange, scrub
from tool_footprint import capture, sanitize, wire
from verify_windows import (
    CATALOG,
    OLD,
    REPORTS,
    attempt_dir,
    calls_in_order,
    matched,
    read,
    sha,
)

# Archive key, batch to replay and separately checked inclusive Rust test lines.
CASES = {
    "instructions-path-validation": (
        1,
        2,
        "plugins/orchestral-project-instructions-fs/tests/discovery.rs",
        78,
        96,
    ),
    "workflow-template-dependency": (
        4,
        3,
        "core/orchestral-core/src/normalizer/mod.rs",
        216,
        235,
    ),
    "full-session-page": (
        3,
        4,
        "core/orchestral-runtime/tests/agent_directory.rs",
        207,
        244,
    ),
    "session-page-wire-cursor": (
        1,
        2,
        "core/orchestral-runtime/tests/session_recall.rs",
        220,
        260,
    ),
}
REPORT = REPORTS / "2026-12-25-verify-repair-result.json"
ARMS = ("original", "range")


def span(lines, start, name):
    # Upper bound on recoverable ranges. No claim about actual scanner buffers.
    body = lines[start - 1 : start - 1 + 64]
    if not body or "fn " + name + "(" not in body[0]:
        raise ValueError("source mismatch")
    prefix = body[0][: len(body[0]) - len(body[0].lstrip())]
    for count, line in enumerate(body[1:], 2):
        if line.strip() and (
            not line.startswith(prefix) or not line[len(prefix)].isspace()
        ):
            if line == prefix + "}" and len("\n".join(body[:count]).encode()) <= 4096:
                return count
            return None
    return None


def augment(page, task):
    for group in page["matches"]:
        if isinstance(group, list):
            group = dict(zip(page["file_columns"], group, strict=True))
        for loc in group.get("nearby_tests", []):
            path = group["path"]
            text = original(path)
            for m in task["mutations"]:
                if m["path"] == path:
                    if text.count(m["before"]) != 1:
                        raise ValueError("ambiguous mutation")
                    text = text.replace(m["before"], m["after"])
            n = loc["line_number"]
            count = span(text.splitlines(), n, loc["name"])
            if count:
                loc["file_read"] = {"offset": n, "limit": count}


def histories(folder, root, task, until):
    log = folder / "meter/turn-1.jsonl"
    batches = list(
        matched(calls_in_order(log), load(folder, "orch", 1, expand_artifacts=False))
    )
    out = {
        arm: [{"role": "user", "content": (folder / "turn-1/prompt.txt").read_text()}]
        for arm in ARMS
    }
    for _, _, batch in batches[:until]:
        for a in batch:
            if a.tool in EDITS:
                raise ValueError("expected pre-edit history")
            for arm, items in out.items():
                result = copy.deepcopy(a.result)
                if a.tool == "text_search" and not a.error and arm == "range":
                    augment(result, task)
                items.extend(exchange(len(items), a.tool, a.args, result))
    if out["original"] == out["range"]:
        raise ValueError("empty intervention")
    worker = read(OLD)["tasks"].index(task["id"])
    return scrub(out, str(root / f"jobs/worker-{worker}/workspace"))


def decision(data, case):
    _, _, target, first, last = CASES[case]
    ranges = []
    tools = []
    for call in data["output"]:
        if call["type"] != "function_call":
            continue
        tool = call["name"]
        tools.append(tool)
        if tool != "file_read":
            continue
        args = json.loads(call["arguments"])
        if args.get("path") not in (target, "./" + target, "/workspace/" + target):
            continue
        start, limit = args.get("offset"), args.get("limit")
        if type(start) == type(limit) == int and start > 0 and limit > 0:
            ranges.append([start, limit])
    details = {"tools": tools, "target_ranges": ranges}
    if data["status"] != "completed" or set(tools) & EDITS:
        return "ineligible", details
    if not any(n <= first and n + size - 1 >= last for n, size in ranges):
        return "no_explicit_cover", details
    if ranges == [[first, last - first + 1]]:
        return "exact", details
    return "covers", details


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    for name in ("first", "second", "audit"):
        ap.add_argument("--" + name, type=Path, required=True)
    args = probe.arguments(ap)
    settings = read(args.settings)
    port = settings.get("connect_port")
    raw = capture(args.settings, args.config, "orch")
    system, tools = sanitize(raw, Path(settings["tools"]["pi"]).resolve().parents[2])
    plan = read(OLD)
    if (
        sha(args.audit) != read(REPORT)["audit"]
        or plan["base"] != BASE
        or sha(CATALOG) != plan["catalog"]
    ):
        raise ValueError("changed receipt")
    tasks = {t["id"]: t for t in read(CATALOG)["tasks"]}
    prompts = {}
    for case, (rep, until, *_) in CASES.items():
        key = [case, rep, "baseline"]
        (row,) = [r for r in read(args.audit)["rows"] if r["order"] == key]
        root = {"original": args.first, "supplement": args.second}[row["window"]]
        folder = attempt_dir(root, plan, key)
        if row["meter"] != sha(folder / "meter/turn-1.jsonl") or row["result"] != sha(
            folder / "result.json"
        ):
            raise ValueError("archive drift")
        for arm, items in histories(folder, root, tasks[case], until).items():
            prompts[case, arm] = {
                "input": [{"role": "system", "content": system}, *items],
                "stream": False,
                "tools": tools,
                "model": probe.MODEL,
            }
    order = probe.schedule([(k,) for k in CASES], ARMS)
    registration = {
        "scope": "Offline upper-bound range simulation for every eligible search location. One proposal only, no dispatch. Never infer assertion coverage from tool proposals. Development cases selected for a known target location.",
        "primary": "One exact explicit target file_read range, completed, no native edit proposal. Require gain >=4/20, 5/5 per case, no loss in explicit covering proposals. Separately inspect shell siblings, unbounded and alternative reads are unclassified. Do not adopt on proposals alone.",
        "cases": CASES,
        "base": BASE,
        "audit": sha(args.audit),
        "orch": settings["identities"]["orch"]["sha256"],
        "driver": sha(Path(__file__)),
        "model": probe.MODEL,
        "effort": "medium",
        "order": order,
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "route": probe.route(port),
        "inputs": {
            case + "-" + arm: hashlib.sha256(wire(body)).hexdigest()
            for (case, arm), body in prompts.items()
        },
    }
    cursor = iter(order)
    probe.execute(
        args,
        json.loads(json.dumps(registration)),
        prompts,
        lambda data: decision(data, next(cursor)[0]),
        "detail",
        connect_port=port,
    )


if __name__ == "__main__":
    main()
