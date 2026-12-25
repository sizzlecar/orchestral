"""Next decision only. Neither execute nor score an unobserved tool result."""

import argparse
import hashlib
import json
from pathlib import Path

import poll_choice as probe
from exercise_receipts import read
from exercises import HERE, sha
from tool_footprint import capture, sanitize, wire

from coverage_choice import recorded

NOTE = "For a bug fix, inspect the relevant test body before editing. Test locations identify declarations only. Use file_read with offset at line_number and limit 32."


def decision(reply):
    tools = []
    for item in reply["output"]:
        if item["type"] == "function_call":
            args = json.loads(item["arguments"])
            tools.append(
                [
                    item["name"],
                    {
                        k: args[k]
                        for k in ("cmd", "path", "offset", "limit")
                        if k in args
                    },
                ]
            )
    return reply["status"], tools


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--rotation", type=Path, required=True)
    args = probe.arguments(ap)
    opts = read(args.settings)
    port = opts.get("connect_port")
    raw = capture(args.settings, args.config, "orch")
    sanitize(raw, Path(opts["tools"]["pi"]).resolve().parents[2])
    receipt = HERE.parent / "reports/2026-12-25-search-handoff.json"
    prefix = recorded(args.rotation, receipt)[:5]
    if prefix[-2]["name"] != "text_search":
        raise ValueError("unexpected history")
    page = json.loads(prefix[-1]["output"])
    if not any(group.get("nearby_tests") for group in page["matches"]):
        raise ValueError("missing locations")
    edited = {**prefix[-1], "output": wire({**page, "test_locations": NOTE}).decode()}
    prompts = {}
    for key, last in [("old", prefix[-1]), ("hint", edited)]:
        prompts["after-search", key] = {
            "model": probe.MODEL,
            "stream": False,
            "tools": raw["tools"],
            "input": [raw["input"][0], *prefix[:-1], last],
        }
    plan = {
        "scope": "Simulated single-field search view after two original calls. No execution or task credit.",
        "primary": "Require 5/5 proposals to read the target test including its assertion and more such proposals than before. No simultaneous edits. Score from arguments, not tool names alone.",
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "route": probe.route(port),
        "driver": sha(Path(__file__)),
        "replay": sha(HERE / "coverage_choice.py"),
        "receipt": sha(receipt),
        "binary": opts["identities"]["orch"]["sha256"],
        "note": NOTE,
        "order": [
            ["after-search", i + 1, a]
            for i in range(5)
            for a in ["old", "hint"][:: 1 if i % 2 == 0 else -1]
        ],
        "requests": {
            a: hashlib.sha256(wire(body)).hexdigest()
            for (_, a), body in prompts.items()
        },
    }
    probe.execute(args, plan, prompts, decision, "calls", connect_port=port)


if __name__ == "__main__":
    main()
