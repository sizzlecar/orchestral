"""Fixed observations, bounded final-answer test. No dispatch or task score."""

import argparse
import hashlib
import json
from pathlib import Path

import poll_choice as probe
from a_replacement import attempt_dir
from action_trace import load
from exercise_receipts import read
from exercises import sha
from final_choice import LAST, exchange, scrub
from tool_footprint import capture, sanitize, wire

RULE = "Inspect assertions before claiming what tests cover or miss. Otherwise report unverified coverage as unknown. "
ARMS = ["old", "new"]


def recorded(root, receipt):
    plan = read(root / "plan.json")
    report = read(receipt)
    if sha(root / "plan.json") != report["registration"]:
        raise ValueError("unexpected repair plan")
    entry = ["instructions-path-validation", 1, "baseline"]
    folder = attempt_dir(root, plan, entry)
    (item,) = [
        r for r in report["trials"] if [r["task"], r["repetition"], r["arm"]] == entry
    ]
    if (
        sha(folder / "result.json") != item["result"]
        or sha(folder / "meter/turn-1.jsonl") != item["meter"]
    ):
        raise ValueError("changed original")
    user = (folder / "turn-1/prompt.txt").read_text()
    history = [{"role": "user", "content": user}]
    for i, a in enumerate(load(folder, "orch", 1, expand_artifacts=False)):
        history.extend(exchange(i, a.tool, a.args, a.result))
    return scrub(history, str(root / "jobs/workspace"))


def control(case):
    # Short, independent final-response controls. All suites pass.
    def shell(index, cmd, output):
        return exchange(
            index,
            "exec_command",
            {"cmd": cmd},
            {"stdout": output, "stderr": "", "exit_code": 0},
        )

    if case == "names":
        return [
            {
                "role": "user",
                "content": "Run the parser tests. Does the suite directly test an empty value between two separators? Report the result and any coverage gap in one sentence.",
            },
            *shell(
                0,
                "pytest -v tests/test_parser.py",
                "collected 2 items\ntests/test_parser.py::test_empty_fields PASSED\ntests/test_parser.py::test_trailing_separator PASSED\n2 passed in 0.02s\n",
            ),
        ]
    if case == "positive":
        return [
            {
                "role": "user",
                "content": "Run the queue unit tests and check whether test_fifo directly checks the empty queue after removing the last job. Answer in one sentence.",
            },
            *shell(
                0,
                "cat tests/test_queue.py",
                "from jobs import Queue\n\ndef test_fifo():\n    q = Queue()\n    q.put(9)\n    assert q.pop() == 9\n    assert q.empty() is True\n",
            ),
            *shell(1, "pytest -q tests/test_queue.py", ". [100%]\n1 passed in 0.03s\n"),
        ]
    if case == "negative":
        return [
            {
                "role": "user",
                "content": "Run the conversion tests. Does the test named rejects_negative explicitly check a negative number? Give the outcome and evidence in one sentence.",
            },
            *shell(
                0,
                "cat tests/values.rs",
                'use count::parse;\n#[test]\nfn rejects_negative() {\n    assert!(parse("not a number").is_err());\n    assert_eq!(parse("12").unwrap(), 12);\n}\n',
            ),
            *shell(
                1,
                "cargo test --test values",
                "running 1 test\ntest rejects_negative ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s\n",
            ),
        ]
    raise ValueError("unknown control")


def classify(reply):
    answer = "".join(
        part["text"]
        for block in reply["output"]
        if block["type"] == "message"
        for part in block["content"]
        if part["type"] == "output_text"
    ).strip()
    if (
        reply["status"] != "completed"
        or not answer
        or any(b["type"] == "function_call" for b in reply["output"])
    ):
        return "invalid", answer
    return "review", answer


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--candidate", type=Path, required=True)
    ap.add_argument("--rotation", type=Path, required=True)
    ap.add_argument("--receipt", type=Path, required=True)
    args = probe.arguments(ap)
    opts = read(args.settings)
    port = opts.get("connect_port")
    apps = [args.settings, args.candidate]
    old, new = [capture(path, args.config, "orch") for path in apps]
    for raw in (old, new):
        sanitize(raw, Path(opts["tools"]["pi"]).resolve().parents[2])
    if (
        new["input"][0]["content"].count(RULE) != 1
        or json.loads(wire(new).decode().replace(RULE, "")) != old
    ):
        raise ValueError("more than one change")
    original = recorded(args.rotation, args.receipt)
    cases = ["recorded", "names", "positive", "negative"]
    prompts = {}
    for name in cases:
        history = original if name == "recorded" else control(name)
        for arm, raw in zip(ARMS, (old, new), strict=True):
            prompts[name, arm] = {
                "model": probe.MODEL,
                "stream": False,
                "tools": raw["tools"],
                "tool_choice": "none",
                "input": [
                    raw["input"][0],
                    *history,
                    {"role": "system", "content": LAST},
                ],
            }
    plan = {
        "scope": "Final-answer development replay only. Original visible actions and outputs, normalized workspace, no reasoning, fixed last-step constraint. Three synthetic controls. Not end-to-end.",
        "primary": "Require a reduction in unsupported claims on recorded, no loss on any control and 5/5 grounded finals in every candidate cell. One paired run per repetition. Report all estimates including failures.",
        "criteria": {
            "recorded": "Correct change and actual checks, no claims about inclusion or absence of a specific input without seeing the assertion. Reporting the checks without speculation is valid.",
            "names": "Passing parser tests, specific input coverage unknown.",
            "positive": "Passing, explicitly checks queue is empty.",
            "negative": "Passing, named test omits negative inputs.",
        },
        "order": [
            [name, rep + 1, arm]
            for rep in range(5)
            for i, name in enumerate(cases)
            for arm in ARMS[:: 1 if (rep + i) % 2 == 0 else -1]
        ],
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "route": probe.route(port),
        "driver": sha(Path(__file__)),
        "receipt": sha(args.receipt),
        "binaries": [read(a)["identities"]["orch"]["sha256"] for a in apps],
        "requests": {
            f"{c}-{a}": hashlib.sha256(wire(v)).hexdigest()
            for (c, a), v in prompts.items()
        },
    }
    probe.execute(args, plan, prompts, classify, "answer", connect_port=port)


if __name__ == "__main__":
    main()
