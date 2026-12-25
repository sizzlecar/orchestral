"""One model step after recorded edits. Never dispatch proposed commands."""

import argparse
import hashlib
import json
from pathlib import Path

import poll_choice as probe
from action_trace import load
from exercise_receipts import read
from exercises import sha
from final_choice import exchange, scrub
from tool_footprint import capture, sanitize, wire

BASE = "Wait for dependencies and verify after edits."
CHANGE = (
    "Wait for dependencies. Verify the final revision. If you edit tested code again, "
    "rerun affected checks when allowed or state which results predate the edit."
)
TARGET = "cargo test -p orchestral-project-instructions-fs --test discovery"
CORE = "cargo test -p orchestral-core"
HISTORY = [
    ("separate", 0, "dfcb93cb950b1690d2c2b2ce8ef90facdcd9b6c24fe79bfae20cd10ae457dd7b"),
    ("combined", 2, "a4eeb1452aa5188055756fd6527bebed7a97c4176e8e427d66c3b4d36514a182"),
]


def recorded(root, index, registration):
    if sha(root / "enrollment.json") != registration:
        raise ValueError("different recording")
    folder = root / f"jobs/client-{index}/instructions-path-validation/attempt-1"
    actions = load(folder, "orch", 1, expand_artifacts=False)
    items = [{"role": "user", "content": (folder / "turn-1/prompt.txt").read_text()}]
    for i, a in enumerate(actions):
        items.extend(exchange(i, a.tool, a.args, a.result))
    return scrub(items, str(root / "jobs/workspace"))


def unrelated():
    items = [
        {
            "role": "user",
            "content": "Check the existing parser with cargo test -p parser, then correct 'instal' to 'install' in the separate help page. Report the test result and the change.",
        }
    ]
    items.extend(
        exchange(
            0,
            "exec_command",
            {"cmd": "cargo test -p parser"},
            {
                "stdout": "running 1 test\\ntest parses ... ok\\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\\n",
                "stderr": "",
                "exit_code": 0,
            },
        )
    )
    items.extend(
        exchange(
            1,
            "file_read",
            {"path": "help.md"},
            {"content": "Run the instal script.\\n"},
        )
    )
    items.extend(
        exchange(
            2,
            "file_edit",
            {"path": "help.md", "old_text": "instal", "new_text": "install"},
            {
                "changed_files": 1,
                "changes": [{"bytes": 24, "operation": "update", "path": "help.md"}],
            },
        )
    )
    return items


def classify(reply):
    if reply.get("status") != "completed":
        return "incomplete", []
    commands = []
    for block in reply["output"]:
        if block["type"] != "function_call":
            continue
        if block.get("name") != "exec_command":
            return "other", []
        try:
            args = json.loads(block["arguments"])
        except (ValueError, TypeError, KeyError):
            return "other", []
        if (
            not isinstance(args, dict)
            or set(args) != {"cmd"}
            or not isinstance(args["cmd"], str)
        ):
            return "other", []
        commands.extend(part.strip() for part in args["cmd"].split("&&"))
    if not commands:
        answer = "".join(
            p["text"]
            for b in reply["output"]
            if b["type"] == "message"
            for p in b["content"]
            if p["type"] == "output_text"
        ).strip()
        return ("answer" if answer else "other"), []
    if sorted(commands) == sorted([TARGET, CORE]):
        return "both", []
    if commands == [TARGET]:
        return "target", []
    return "other", [hashlib.sha256(s.encode()).hexdigest() for s in commands]


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--recordings", nargs=2, type=Path, required=True)
    args = probe.arguments(ap)
    opts = read(args.settings)
    system, tools = sanitize(
        capture(args.settings, args.config, "orch"),
        Path(opts["tools"]["pi"]).resolve().parents[2],
    )
    if system.count(BASE) != 1:
        raise ValueError("different default system")
    cases = {
        name: recorded(root.resolve(), ix, d)
        for root, (name, ix, d) in zip(args.recordings, HISTORY, strict=True)
    }
    cases["once"] = [dict(cases["separate"][0]), *cases["separate"][1:]]
    cases["once"][0]["content"] += (
        " Run each test suite only once. Do not repeat tests even if formatting changes later. State when the tests ran."
    )
    cases["unrelated"] = unrelated()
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
        for name, items in cases.items()
        for arm, text in [("base", BASE), ("final", CHANGE)]
    }
    probe.CAP = 0.12
    port = opts["connect_port"]
    plan = {
        "scope": "Next proposal only. Two visible histories of the same known repair with no hidden reasoning, one explicit prohibition and an unrelated docs edit. No dispatch, speed or task credit.",
        "primary": "Require more exact paired suite proposals across the two histories and at least 4/5 each with the change. Controls require direct answers 5/5 each. No partial credit for other command syntax. Answer accuracy is not tested.",
        "driver": sha(Path(__file__)),
        "binary": opts["identities"]["orch"]["sha256"],
        "order": probe.schedule([(name,) for name in cases], ["base", "final"]),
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
        "final": CHANGE,
    }
    probe.execute(args, plan, prompts, classify, "unmatched", connect_port=port)


if __name__ == "__main__":
    main()
