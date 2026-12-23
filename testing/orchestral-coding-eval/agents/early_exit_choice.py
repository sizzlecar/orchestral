"""Isolate the first decision after a live launch already printed output."""

import argparse
import hashlib
import json
import re
from pathlib import Path

import poll_choice as probe
from a_replacement import attempt_dir
from action_trace import load
from exercises import sha
from final_choice import exchange, history_request, scrub
from pending_choice import EXPLICIT_NOTE, classify
from pending_panel import REGISTRATION
from response_rounds import matched, read
from score import calls_in_order
from verification_choice import SYSTEM

RESULTS = REGISTRATION.with_name("2026-12-23-pending-results.json")
ENTRY = ("activity-body-bound", 1, "orch")
ARMS = {"original": None, "early": EXPLICIT_NOTE}
BACKGROUND = ["preview", "monitor"]
FIXED = {
    "dotnet": (
        "Run the solution tests and check for whitespace errors in the diff. Summarize both outcomes.",
        "dotnet test",
        "Passed! - Failed: 0, Passed: 32, Skipped: 0, Total: 32\n",
        True,
    ),
    "gradle": (
        "执行整个项目的 Gradle 检查，告诉我最终结果。",
        "./gradlew check",
        "BUILD SUCCESSFUL in 8s\n9 actionable tasks: 9 executed\n",
        False,
    ),
    "make": (
        "Verify the release with make check and report the result.",
        "make check",
        "All 17 checks passed\n",
        False,
    ),
    "preview": (
        "Start the preview. Report the URL as soon as it is listening. Leave it running and do not wait for exit.",
        "hugo server",
        "Web Server is available at http://localhost:1313/\n",
        False,
    ),
    "monitor": (
        "启动持续监控，第一批探测完成就保持后台运行，不要等退出。同时检查 git diff --check，汇报这两项。",
        "make monitor",
        "First health checks passed, monitoring for changes\n",
        True,
    ),
}


def batch(pairs):
    return [call for call, _ in pairs] + [output for _, output in pairs]


def original(root):
    report = read(RESULTS)
    if sha(REGISTRATION) != report["registration"]:
        raise ValueError("development plan drift")
    (obs,) = [
        row
        for row in report["observations"]
        if (row["task"], row["repetition"], row["arm"]) == ENTRY
    ]
    folder = attempt_dir(root, read(REGISTRATION), ENTRY)
    if sha(folder / "result.json") != obs["result"] or any(
        obs["metrics"][field] != 1
        for field in ("unknown_test_exit", "target_before_unknown_exit")
    ):
        raise ValueError("unexpected original outcome")
    actions = load(folder, "orch", 1)
    rounds = list(matched(calls_in_order(folder / "meter/turn-1.jsonl"), actions))
    live, sibling = rounds[-2][2]
    if (
        rounds[-1][2]
        or live.tool != "exec_command"
        or live.result.get("alive") is not True
        or live.result.get("session_id") != 4
        or "exit_code" in live.result
        or "4 passed" not in live.result["stdout"]
        or sibling.tool != "exec_command"
        or sibling.result.get("exit_code") != 0
    ):
        raise ValueError("expected a direct answer after a mixed completion batch")
    items = [{"role": "user", "content": (folder / "turn-1/prompt.txt").read_text()}]
    for _, _, group in rounds:
        items.extend(
            batch(
                [
                    exchange(len(items) + i, a.tool, a.args, a.result)
                    for i, a in enumerate(group)
                ]
            )
        )
    (workspace,) = {a.args["workdir"] for a in actions if "workdir" in a.args}
    clean = re.sub(
        rb"/private/tmp/orch-[0-9a-f]{24}/[0-9a-f]{32}/",
        b"/tmp/run/",
        probe.wire(items),
    )
    return scrub(json.loads(clean), workspace)


def synthetic(key):
    task, cmd, stdout, sibling = FIXED[key]
    pairs = [
        exchange(
            0,
            "exec_command",
            {"cmd": cmd, "yield_time_ms": 1000},
            {
                "alive": True,
                "session_id": 4,
                "stderr": "",
                "stdout": stdout,
                "next": probe.HINTS["explicit"].replace(
                    '"session_id":3', '"session_id":4'
                ),
            },
        )
    ]
    if sibling:
        pairs.append(
            exchange(
                1,
                "exec_command",
                {"cmd": "git diff --check"},
                {"exit_code": 0, "stderr": "", "stdout": ""},
            )
        )
    return [{"role": "user", "content": task}, *batch(pairs)]


def paired(history, tools, system):
    for arm, note in ARMS.items():
        body = history_request(history, tools, system)
        if note:
            body["input"].append({"role": "system", "content": note})
        yield arm, body


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    opts = probe.arguments(parser)
    tools, system = probe.schemas(opts.settings, opts.config, system_digest=SYSTEM)
    histories = {"original": original(opts.root), **{k: synthetic(k) for k in FIXED}}
    prompts = {
        (case, arm): body
        for case, history in histories.items()
        for arm, body in paired(history, tools, system)
    }
    study = {
        "scope": "Next decision only. Sanitized public development history preserving tool batches without prior model reasoning or final answer. Three synthetic transfers and two leave-running controls. No dispatch or task credit.",
        "primary": "Single empty completion poll >=30s for the live session. Require >=4 additional long choices across 20 verification decisions, >=4/5 on the original with no decline, no decline in aggregate on transfers, and no fewer direct answers on either background control. Answer timing alone does not establish correctness.",
        "source": sha(RESULTS),
        "original": list(ENTRY),
        "background": BACKGROUND,
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "order": probe.schedule([(k,) for k in histories], ARMS),
        "hints": ARMS,
        "runner": sha(Path(__file__)),
        "dependencies": {
            name: sha(Path(__file__).with_name(name + ".py"))
            for name in (
                "action_trace",
                "final_choice",
                "pending_choice",
                "poll_choice",
                "response_rounds",
                "meter",
                "native",
                "native_evidence",
                "score",
            )
        },
        "binary": read(opts.settings)["identities"]["orch"]["sha256"],
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(v)).hexdigest()
            for (k, a), v in prompts.items()
        },
    }
    probe.execute(opts, study, prompts, classify, "ms")


if __name__ == "__main__":
    main()
