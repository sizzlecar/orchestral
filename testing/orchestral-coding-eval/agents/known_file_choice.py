"""Paired first actions for known-file lookups. Do not execute model proposals."""

import copy
import hashlib
import json
from pathlib import Path

import poll_choice as probe
from exercises import sha
from meter import route
from owner_handoff import PROMPTS
from tool_footprint import capture, sanitize

CASES = {
    "table": (PROMPTS[0], "routes.tsv", "cedar"),
    "event": (
        "In logs/build.txt find the entry with job ID bx42 and report the worker id. Read only.",
        "logs/build.txt",
        "bx42",
    ),
    "symbol": (
        "请只读检查 src/worker.rs，定位 flush_queue 的定义并告诉我函数签名。",
        "src/worker.rs",
        "flush_queue",
    ),
    "range": (
        "Quote lines 120 through 127 of src/router.rs exactly. Do not make changes.",
        "src/router.rs",
        None,
    ),
    "whole": (
        "请读完 docs/release.md 的全部内容再概括主要变化。不要编辑。",
        "docs/release.md",
        None,
    ),
}
ALT = "Read a UTF-8 file or 1-indexed line range. For a specific match in a known file, start with text_search using path. Check truncation. Continue at next_offset if needed."


def classify(data, name):
    _, path, needle = CASES[name]
    calls = [c for c in data["output"] if c["type"] == "function_call"]
    tools = [c["name"] for c in calls]
    if data["status"] != "completed" or len(calls) != 1:
        return "other", tools
    args = json.loads(calls[0]["arguments"])
    tool = tools[0]
    if needle:
        if (
            tool == "text_search"
            and needle in args.get("pattern", "")
            and (args.get("path") == path or args.get("include") == path)
        ):
            return "scoped_search", tools
    elif tool == "file_read" and args.get("path") == path:
        start = args.get("offset", 1)
        if (name == "whole" and start == 1) or (
            name == "range" and start == 120 and args.get("limit") == 8
        ):
            return "direct_read", tools
    return "other", tools


def main():
    args = probe.arguments()
    settings = json.loads(args.settings.read_bytes())
    first = capture(args.settings, args.config, "orch")
    system, tools = sanitize(first, Path(settings["tools"]["pi"]))
    arms = ["original", "alternative"]
    order = [
        [name, i + 1, arm]
        for i in range(2)
        for j, name in enumerate(CASES)
        for arm in arms[:: (-1) ** (i + j)]
    ]
    bodies = {}
    for name, (prompt, _, _) in CASES.items():
        for arm in arms:
            spec = copy.deepcopy(tools)
            (read,) = [t for t in spec if t["name"] == "file_read"]
            if arm == "alternative":
                read["description"] = ALT
            bodies[name, arm] = {
                "input": [
                    {"role": "system", "content": system},
                    {"role": "user", "content": prompt},
                ],
                "model": probe.MODEL,
                "tools": spec,
                "stream": False,
            }
    port = settings["connect_port"]
    probe.CAP = 0.06
    plan = {
        "scope": "First action only, fresh requests. Native system text and tools with only file_read description varied. No task completion, latency or formal credit. No actions executed.",
        "criteria": "On table, event and symbol count single file-scoped text_search with the target. Advance only if at least two more hits, no case regresses and all four alternative controls use direct file_read. Report other tools separately.",
        "model": probe.MODEL,
        "effort": "medium",
        "output_limit": probe.OUTPUT,
        "cap": probe.CAP,
        "route": route(port),
        "order": order,
        "binary": settings["identities"]["orch"]["sha256"],
        "alternative": ALT,
        "sources": {
            p: sha(Path(__file__).with_name(p))
            for p in (
                "known_file_choice.py",
                "poll_choice.py",
                "meter.py",
                "owner_handoff.py",
                "tool_footprint.py",
            )
        },
        "inputs": {
            f"{k}-{a}": hashlib.sha256(probe.wire(v)).hexdigest()
            for (k, a), v in bodies.items()
        },
    }
    it = iter(order)
    probe.execute(
        args,
        plan,
        bodies,
        lambda data: classify(data, next(it)[0]),
        "tools_called",
        connect_port=port,
    )


if __name__ == "__main__":
    main()
