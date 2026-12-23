"""Measure tool selection with distinct foreground and session launch names."""

import copy
import hashlib
import json
from pathlib import Path

import launch_choice as launch
import poll_choice as probe
from exercises import sha
from verification_choice import SYSTEM

ARMS = ("native", "separate")
EXTRA = (
    ("lint", "make lint", "Run this command, wait for the result and report failures."),
    ("index", "python build_index.py", "执行命令，完成后回复索引是否创建成功。"),
    (
        "pipe",
        "python worker.py",
        "Start this program without a TTY. Keep stdin open for later input, return after 400 milliseconds. Do not send input yet.",
    ),
    (
        "reader",
        "node consume.js",
        "不使用伪终端，保留标准输入以便稍后发送内容。启动命令，等待 700 毫秒后返回，不要发送数据。",
    ),
)
CASES = (*launch.CASES, *EXTRA)
SUBSET = {"tty", "stdin_open", "wait_mode", "yield_time_ms"}
SESSION = "start_process"
DEFAULTS = "Defaults: wait for exit (60s), or output for tty/controlled input (10s). Omit yield_time_ms for builds and tests."
FOREGROUND = "Foreground, wait for exit up to 60s. Use start_process for background, interaction or a custom wait."
CUSTOM = "Use only for background, interaction or a custom wait. Keep stdin closed unless later input is requested. Default wait for exit (60s), or output for tty/open stdin (10s)."


def separate(tools):
    items = copy.deepcopy(tools)
    (command,) = [t for t in items if t["name"] == "exec_command"]
    if command["description"].count(DEFAULTS) != 1 or any(
        t["name"] == SESSION for t in items
    ):
        raise ValueError("unexpected schema")
    session = copy.deepcopy(command)
    session["name"] = SESSION
    session["description"] = session["description"].replace(DEFAULTS, CUSTOM)
    command["description"] = command["description"].replace(DEFAULTS, FOREGROUND)
    for name in SUBSET:
        del command["parameters"]["properties"][name]
    items.insert(items.index(command) + 1, session)
    return items


def request(case, arm, tools, system):
    body = launch.request(case, "implicit", tools, system)
    (prior,) = [a for a in body["input"] if a.get("type") == "function_call"]
    if case in EXTRA:
        values = json.loads(prior["arguments"])
        del values["yield_time_ms"]
        prior["arguments"] = probe.wire(values).decode()
    if arm == "separate":
        body["tools"] = separate(body["tools"])
        if case not in EXTRA:
            prior["name"] = SESSION
    return body


def classify(data, arm):
    calls = [a for a in data.get("output", []) if a["type"] == "function_call"]
    if len(calls) != 1 or data.get("status") != "completed":
        return "other", {}
    call = calls[0]
    name = call.get("name")
    if name != "exec_command" and (arm != "separate" or name != SESSION):
        return "other", {}
    try:
        args = json.loads(call["arguments"])
    except (KeyError, TypeError, ValueError):
        return "other", {}
    if not isinstance(args, dict) or (
        name == "exec_command" and arm == "separate" and SUBSET.intersection(args)
    ):
        return "other", {"invalid": True}
    normalized = dict(data, output=[dict(call, name="exec_command")])
    label, detail = launch.explain(normalized)
    detail["session_tool"] = name == SESSION
    extra = next((k for k, c, _ in EXTRA if args.get("cmd") == c), None)
    if not extra:
        return label, detail
    detail["command"] = extra
    if not detail["workdir_ok"] or (args.get("tty", False) is not False):
        return "other", detail
    delay = args.get("yield_time_ms", 60000)
    tokens = args.get("max_output_tokens", 1)
    if type(delay) is not int or type(tokens) is not int or tokens <= 0:
        return "other", detail
    mode = args.get("wait_mode", "completion")
    if extra in ("pipe", "reader"):
        ok = (
            args.get("stdin_open") is True
            and detail["extra_fields"] == 1
            and mode in ("output", "completion")
            and delay == {"pipe": 400, "reader": 700}[extra]
        )
    else:
        ok = detail["extra_fields"] == 0 and mode == "completion" and delay >= 30000
    return (extra if ok else "other"), detail


def main():
    args = probe.arguments()
    tools, system = probe.schemas(args.settings, args.config, system_digest=SYSTEM)
    inputs = {(c[0], a): request(c, a, tools, system) for c in CASES for a in ARMS}
    plan = {
        "scope": "Synthetic decisions only. No dispatch, release or end-to-end claim. First eight use an equivalent short prior inspection, new cases use a normal prior inspection.",
        "variable": "Separate names and descriptions for foreground and session launches with identical underlying wait semantics. Unchanged system and poll schema.",
        "primary": "Original four foreground choices >=16/20 and improvement >=4. No loss on the two additional foreground cases, >=9/10.",
        "guards": "TTY, short non-TTY and explicitly open stdin must each reach 9/10 and not regress. Reject invalid session overrides on the restricted tool.",
        "arms": list(ARMS),
        "model": probe.MODEL,
        "output": probe.OUTPUT,
        "effort": "medium",
        "usd_cap": probe.CAP,
        "order": probe.schedule(CASES, ARMS),
        "binary": json.loads(args.settings.read_text())["identities"]["orch"]["sha256"],
        "sources": {
            p.name: sha(p)
            for p in map(Path, (__file__, launch.__file__, probe.__file__))
        },
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(v)).hexdigest()
            for (k, a), v in inputs.items()
        },
    }
    schedule = iter(plan["order"])
    probe.execute(
        args,
        plan,
        inputs,
        lambda data: classify(data, next(schedule)[2]),
        "observation",
    )


if __name__ == "__main__":
    main()
