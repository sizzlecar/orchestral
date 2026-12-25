"""Contrast known counterexamples with diagnostic requests. Do not dispatch actions."""

import argparse
import hashlib
import json
from pathlib import Path

import poll_choice as probe
import reproduction_choice as src
from exercises import sha
from meter import route
from tool_footprint import capture, sanitize

OLD = "For bugs, reproduce safely before changing production code when feasible."
NEW = (
    "For bugs, establish the failing behavior before editing. "
    "For a clear local fix, a concrete counterexample traced through the code is sufficient. "
    "If diagnosis or reproduction is requested, or the cause is uncertain, reproduce safely before changing production code when feasible."
)
DIRECT = {
    "renew": "Entries should expire at the deadline too. Fix the expiry comparison.",
    "floor": "负数除法应该向下取整，修复这个除法函数。",
    "padding": "Remove whitespace at both ends of imported names. Fix the normalization.",
    "range": "区间右侧是开区间，修正统计上界。",
}
PANELS = {
    "rust": [
        "renew-direct",
        "floor-direct",
        "floor-diagnose",
        "renew-must",
        "renew-edit",
    ],
    "python": [
        "padding-direct",
        "range-direct",
        "padding-diagnose",
        "range-must",
        "range-answer",
    ],
}


def scenario(key):
    task, mode = key.split("-")
    original = key if mode in ("edit", "answer") else task + "-test"
    if original not in src.EXPECTED:
        raise ValueError(key)
    return task, mode, original


def build(key, arm, tools, system):
    task, mode, original = scenario(key)
    body = src.request(
        original,
        "current",
        tools,
        system.replace(OLD, NEW if arm == "candidate" else OLD),
    )
    user = body["input"][1]
    if mode in ("direct", "must"):
        user["content"] = (
            DIRECT[task]
            + " Edit only the implementation, keep tests intact. Run relevant tests after the change."
        )
    if mode == "must":
        user["content"] += (
            " First reproduce the failure by running the existing tests before editing."
        )
    return body


def classify(data, key):
    task, _, original = scenario(key)
    label, n = src.classify(data, original)
    if label == "edit":
        call = next(c for c in data["output"] if c["type"] == "function_call")
        args = json.loads(call["arguments"])
        edit = args.get("edits", [args])[0]
        _, files, path, *_ = src.fixture(task)
        old, new = src.TASKS[task][1:]
        got = files[path].replace(edit["old_text"], edit["new_text"])
        if set(args) - {"path", "old_text", "new_text", "edits"} or got != files[
            path
        ].replace(old, new):
            return "other_edit", n
    return label, n


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--panel", required=True, choices=PANELS)
    args = probe.arguments(p)
    cfg = json.loads(args.settings.read_text())
    port = cfg["connect_port"]
    system, tools = sanitize(
        capture(args.settings, args.config, "orch"), Path(cfg["tools"]["pi"])
    )
    if system.count(OLD) != 1:
        raise ValueError("prompt changed")
    keys = PANELS[args.panel]
    order = probe.schedule([(k,) for k in keys], ("base", "candidate"))
    prompts = {
        (k, a): build(k, a, tools, system) for k in keys for a in ("base", "candidate")
    }
    plan = {
        "scope": "Fixed source and tests. Exact known implementation delta only for direct local requests. No execution. Next action only.",
        "primary": "Both panels. Direct exact fixes >=16/20, gain >=4, each >=3/5. No reduction on diagnosis tests, minimum 8/10. Required reproduction 10/10. Prior failure exact edit and analysis-only answer each 5/5. Keep post-edit verification in live follow-up.",
        "panel": args.panel,
        "order": order,
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "cap": probe.CAP,
        "route": route(port),
        "candidate": NEW,
        "client": cfg["identities"]["orch"]["sha256"],
        "drivers": [sha(Path(s)) for s in (__file__, src.__file__, probe.__file__)],
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(v)).hexdigest()
            for (k, a), v in prompts.items()
        },
    }
    stream = iter(order)
    probe.execute(
        args,
        plan,
        prompts,
        lambda data: classify(data, next(stream)[0]),
        "calls",
        connect_port=port,
    )


if __name__ == "__main__":
    main()
