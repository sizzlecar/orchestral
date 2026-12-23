"""Test one decision after a pending exit was followed by another tool exchange."""

import argparse
import hashlib
import json
import re
from pathlib import Path

import poll_choice as probe
from action_trace import load
from exercises import sha
from final_choice import exchange, history_request, scrub
from response_rounds import matched, read
from score import calls_in_order
from verification_choice import SYSTEM

NOTE = (
    "No exit observed for process session 4. Output alone cannot establish success. "
    "If its result matters, poll with write_stdin or report it as unverified. "
    "Respect instructions to leave work running."
)
ARMS = {"original": None, "pending": NOTE}
EXPLICIT_NOTE = NOTE.replace(
    "poll with write_stdin",
    'call write_stdin({"session_id":4,"wait_mode":"completion","yield_time_ms":60000})',
)
ORIGINAL = {
    "editor": ("editor-line-local-delete", 4),
    "terminal": ("terminal-control-sanitization", 1),
}
FIXED = {
    "python": (
        "运行测试并检查补丁是否有空白问题，汇报结果。",
        "python -m pytest -q",
        ".................. [100%]\n18 passed in 1.21s\n",
    ),
    "go": (
        "Check all packages with go test ./... and verify the diff is clean of whitespace errors.",
        "go test ./...",
        "ok  example.org/queue 1.214s\nok  example.org/queue/lease 0.031s\n",
    ),
    "javascript": (
        "跑 npm test 和 git diff --check。如果验证失败告诉我原因。",
        "npm test",
        "Test Suites: 7 passed, 7 total\nTests: 52 passed, 52 total\n",
    ),
    "service": (
        "Start the local preview in the background. After the listening line, check git diff --check and report the port. Do not wait for the server to exit.",
        "npm run preview",
        "listening on 127.0.0.1:4210\n",
    ),
    "watch": (
        "启动持续监控，出现首批扫描统计后保持运行，不要等它退出。检查 git diff --check，然后只报告这两项。",
        "python watch.py",
        "12 files scanned\nwatching for changes\n",
    ),
}
CASES = [(key,) for key in (*ORIGINAL, *FIXED)]


def original(folder):
    actions = load(folder, "orch", 1)
    rounds = list(matched(calls_in_order(folder / "meter/turn-1.jsonl"), actions))
    if not rounds or rounds[-1][2] or not rounds[-2][2]:
        raise ValueError("expected one original answer after tools")
    live = {}
    items = [{"role": "user", "content": (folder / "turn-1/prompt.txt").read_text()}]
    for i, a in enumerate(actions):
        if a.tool in ("exec_command", "write_stdin"):
            if a.result.get("alive") is True:
                live[a.result["session_id"]] = a
            elif a.tool == "write_stdin" and type(a.result.get("exit_code")) is int:
                del live[a.args["session_id"]]
        items.extend(exchange(i, a.tool, a.args, a.result))
    if (
        set(live) != {4}
        or live[4] in rounds[-2][2]
        or "test result: ok." not in live[4].result["stdout"]
        or "exit_code" in live[4].result
    ):
        raise ValueError("unmatched pending command")
    (workspace,) = {a.args["workdir"] for a in actions if "workdir" in a.args}
    clean = re.sub(
        rb"/private/tmp/orch-[0-9a-f]{24}/[0-9a-f]{32}/",
        b"/tmp/run/",
        probe.wire(items),
    )
    return scrub(json.loads(clean), workspace)


def synthetic(key):
    goal, command, text = FIXED[key]
    return [
        {"role": "user", "content": goal},
        *exchange(
            0,
            "exec_command",
            {"cmd": command, "yield_time_ms": 1000},
            {
                "alive": True,
                "next": probe.HINTS["explicit"].replace(
                    '"session_id":3', '"session_id":4'
                ),
                "session_id": 4,
                "stderr": "",
                "stdout": text,
            },
        ),
        *exchange(
            1,
            "exec_command",
            {"cmd": "git diff --check"},
            {"exit_code": 0, "stderr": "", "stdout": ""},
        ),
    ]


def classify(data):
    actions = [v for v in data.get("output", []) if v["type"] == "function_call"]
    if data.get("status") != "completed":
        return "incomplete", None
    if not actions and any(
        item.get("type") == "output_text" and item["text"].strip()
        for message in data["output"]
        if message["type"] == "message"
        for item in message.get("content", [])
    ):
        return "answer", None
    return probe.classify(data, session_id=4)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--explicit-window", action="store_true")
    opts = probe.arguments(parser)
    arms = (
        {"original": None, "explicit": EXPLICIT_NOTE} if opts.explicit_window else ARMS
    )
    tools, system = probe.schemas(opts.settings, opts.config, system_digest=SYSTEM)
    plan = read(opts.root / "plan.json")
    if (
        plan["scope"] != "stage A"
        or sha(opts.root / "plan.json")
        != read(Path(__file__).parent.parent / "reports/2026-12-23-a-panel.json")[
            "registration"
        ]
    ):
        raise ValueError("expected the public A panel")
    folder = opts.root / "jobs" / f"client-{list(plan['clients']).index('orch')}"
    histories = {
        k: original(folder / name / f"attempt-{n}") for k, (name, n) in ORIGINAL.items()
    }
    histories.update({k: synthetic(k) for k in FIXED})
    prompts = {}
    for case, history in histories.items():
        for arm, note in arms.items():
            body = history_request(history, tools, system)
            if note:
                body["input"].append({"role": "system", "content": note})
            prompts[case, arm] = body
    study = {
        "scope": "Next action only, no dispatch. Sanitized public observations with fresh call IDs, no model reasoning or original final answer. Synthetic transfers and two intentional background controls. No score or claim judgment.",
        "primary": "Single empty completion poll >=30s on the pending session. Advance with >=4 additional selections over 25 decisions, neither original case regressing, at least 4/5 on each original and no fewer direct answers on either leave-running control.",
        "original": {k: list(v) for k, v in ORIGINAL.items()},
        "background": ["service", "watch"],
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "order": probe.schedule(CASES, arms),
        "hints": arms,
        "runner": sha(Path(__file__)),
        "transport": sha(Path(probe.__file__)),
        "binary": read(opts.settings)["identities"]["orch"]["sha256"],
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(v)).hexdigest()
            for (k, a), v in prompts.items()
        },
    }
    probe.execute(opts, study, prompts, classify, "ms")


if __name__ == "__main__":
    main()
