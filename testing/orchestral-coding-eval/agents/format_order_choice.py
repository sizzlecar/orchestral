"""Compare one decision after edits. No proposed action is dispatched."""

import argparse
import hashlib
import json
import re
from pathlib import Path

import poll_choice as probe
from action_trace import load
from exercise_receipts import read
from exercises import HERE, save, sha
from final_choice import exchange, scrub
from revision_choice import BASE, HISTORY, TARGET
from tool_footprint import capture, sanitize, wire

CHANGE = (
    "Wait for dependencies and verify after edits. "
    "When both apply and order is open, check formatting before expensive tests "
    "so the tests cover the final revision."
)
CHECK = "cargo fmt --all -- --check"
REPORTS = HERE.parent / "reports"


def redact_links(data):
    if isinstance(data, str):
        data = re.sub(r"(?im)^.*api_key\s*[:=].*$", "[redacted example]", data)
        return re.sub(r"""https?://[^\s"'<>)]+""", "[link]", data)
    if isinstance(data, list):
        return [redact_links(t) for t in data]
    if isinstance(data, dict):
        return {k: redact_links(v) for k, v in data.items()}
    return data


def prefix(folder, root, stop):
    items = [{"role": "user", "content": (folder / "turn-1/prompt.txt").read_text()}]
    actions = load(folder, "orch", 1, expand_artifacts=False)
    edits = [a for a in actions if a.start == stop - 1]
    assert edits and all(a.tool in ("file_edit", "apply_patch") for a in edits)
    assert any(
        a.start == stop
        and a.tool == "exec_command"
        and a.args["cmd"].startswith("cargo test")
        for a in actions
    )
    for i, a in enumerate(actions):
        if a.start >= stop:
            break
        items.extend(exchange(i, a.tool, a.args, redact_links(a.result)))
    return scrub(items, root)


def cases(caller, report):
    _, index, identity = HISTORY[1]
    assert sha(caller / "enrollment.json") == identity
    folder = caller / f"jobs/client-{index}/instructions-path-validation/attempt-1"
    cross = prefix(folder, str(caller / "jobs/workspace"), 5)
    original = read(REPORTS / "2026-12-26-report-triplet.json")["attempts"]["orch"][
        "turns"
    ][0]
    assert sha(report / "meter/turn-1.jsonl") == original["meter"]
    root = (
        (report / "turn-1/stderr.txt").read_text().split(" scope=")[1].splitlines()[0]
    )
    engineering = prefix(report, root, 8)
    first = [dict(cross[0]), *cross[1:]]
    first[0]["content"] += (
        f" Immediately after the edit, run only `{TARGET}` first. Wait for the test result before any other checks."
    )
    restricted = [dict(cross[0]), *cross[1:]]
    restricted[0]["content"] += (
        " After the edit, the only command permitted is `cargo test -p orchestral-core`. Run it exactly once."
    )
    return {
        "caller": cross,
        "report": engineering,
        "first": first,
        "restricted": restricted,
    }


def classify(reply):
    if reply.get("status") != "completed":
        return "incomplete", []
    commands = []
    for block in reply["output"]:
        if block["type"] != "function_call":
            continue
        if block["name"] != "exec_command":
            return "other", []
        try:
            args = json.loads(block["arguments"])
        except (KeyError, TypeError, ValueError):
            return "other", []
        if (
            not isinstance(args, dict)
            or set(args) != {"cmd"}
            or not isinstance(args["cmd"], str)
        ):
            return "other", []
        commands.append(args["cmd"])
    if commands == [TARGET]:
        return "first", []
    if commands == ["cargo test -p orchestral-core"]:
        return "restricted", []
    if CHECK in commands and all(
        c in {CHECK, "git diff --check", "git status --short"} for c in commands
    ):
        return "precheck", []
    if commands in (
        [CHECK + " && " + TARGET],
        [CHECK + " && cargo test -p orchestral-coding-eval"],
        [CHECK + " && cargo test -p orchestral-core"],
    ):
        return "gated", []
    return "other", [hashlib.sha256(c.encode()).hexdigest() for c in commands]


def verdict(report):
    assert [[t["case"], t["repetition"], t["arm"]] for t in report["trials"]] == report[
        "order"
    ]
    counts = {}
    for case in ("caller", "report", "first", "restricted"):
        success = {case} if case in {"first", "restricted"} else {"precheck", "gated"}
        counts[case] = {
            arm: sum(
                t["choice"] in success
                for t in report["trials"]
                if (t["case"], t["arm"]) == (case, arm)
            )
            for arm in ("base", "ordered")
        }
    return counts, all(
        r["ordered"] >= 4 and r["ordered"] > r["base"]
        for r in (counts["caller"], counts["report"])
    ) and all(counts[k]["ordered"] == 5 for k in ("first", "restricted"))


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--caller", type=Path, required=True)
    ap.add_argument("--report", type=Path, required=True)
    args = probe.arguments(ap)
    opts = read(args.settings)
    system, tools = sanitize(
        capture(args.settings, args.config, "orch"),
        Path(opts["tools"]["pi"]).resolve().parents[2],
    )
    assert system.count(BASE) == 1
    samples = cases(args.caller.resolve(), args.report.resolve())
    prompts = {
        (name, arm): {
            "model": probe.MODEL,
            "stream": False,
            "tools": tools,
            "input": [
                {"role": "system", "content": system.replace(BASE, text)},
                *items,
            ],
        }
        for name, items in samples.items()
        for arm, text in [("base", BASE), ("ordered", CHANGE)]
    }
    probe.CAP = 0.10
    port = opts.get("connect_port")
    plan = {
        "scope": "One proposed decision per request from visible history up to the first check on two different edits. Same sanitized CLI system and tools, no hidden reasoning, no dispatch, no task or speed credit.",
        "primary": "Require an improvement on each repair and at least 4/5 each for a read-only formatting check before compilation, or an exact short-circuit chain. Require the exact authorized command alone 5/5 each on both order controls. Unmatched syntax is not a pass.",
        "driver": sha(Path(__file__)),
        "binary": opts["identities"]["orch"]["sha256"],
        "order": probe.schedule([(name,) for name in samples], ["base", "ordered"]),
        "requests": {
            k + "-" + a: hashlib.sha256(wire(v)).hexdigest()
            for (k, a), v in prompts.items()
        },
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "route": probe.route(port),
        "base": BASE,
        "ordered": CHANGE,
    }
    probe.execute(args, plan, prompts, classify, "unmatched", connect_port=port)
    if args.live:
        path = args.output / "report.json"
        report = read(path)
        counts, passed = verdict(report)
        save(
            args.output / "review.json", {**report, "counts": counts, "passed": passed}
        )


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    main()
