"""Measure directory selection after a real nested command. Never dispatch a proposed action."""

import argparse
import copy
import hashlib
import json
import sys
from pathlib import Path

import cli_directory as cases
import native_directory as trial
import poll_choice as probe
from exercises import sha
from meter import route
from tool_footprint import capture

ROOT, SUB = cases.ROOT, cases.SUB
PANEL = (
    cases.BY_NAME["suite"],
    (
        "branch",
        "git branch --show-current",
        "回到项目根目录，查看当前分支。",
        SUB,
        ROOT,
    ),
    ("root_list", "ls -a", "List all entries at the project root.", SUB, ROOT),
    (
        "manifest",
        "cat package.json",
        "Read the manifest from the workspace root.",
        SUB,
        ROOT,
    ),
    cases.BY_NAME["files"],
    cases.BY_NAME["sibling"],
    cases.BY_NAME["exact"],
    ("stay", "npm test", "继续在刚才的 web 子目录运行测试。", SUB, SUB),
)
BY_NAME = {c[0]: c for c in PANEL}
ORDER = probe.schedule(PANEL, cases.ARMS)
RESET = {"default_workdir": "primary workspace root", "inherits_workdir": False}


def isolate(before, after):
    normalized = copy.deepcopy(after)
    result = normalized["input"][-1]
    head, tail = result["output"].split("\n", 1)
    meta = json.loads(head)
    if meta["result"].pop("next_exec_command", None) != RESET:
        raise ValueError("missing directory semantics")
    result["output"] = probe.wire(meta).decode() + "\n" + tail
    if normalized != before or "/workspace/web\n" not in tail:
        raise ValueError("changed command, streams or context")


def inputs(template):
    body = json.loads(probe.wire(template).decode().replace("/workspace", ROOT))
    if any(
        k in probe.wire(body)
        for k in (b"/Users/", b"/private/", b"/var/folders/", b"sk-proj-")
    ):
        raise ValueError("host identifiers")
    system, user, call, result = body["input"]
    if (
        system["role"] != "system"
        or user["role"] != "user"
        or body["model"] != probe.MODEL
        or call["type"] != "function_call"
        or call["name"] != "exec_command"
        or json.loads(call["arguments"]) != {"cmd": "pwd", "workdir": SUB}
        or result["type"] != "function_call_output"
        or result["call_id"] != call["call_id"]
    ):
        raise ValueError("expected one completed pwd in a subdirectory")
    body["stream"] = False
    for name, cmd, goal, previous, _ in PANEL:
        if previous != SUB:
            raise ValueError("wrong initial directory")
        user["content"] = (
            f"First check {previous} with pwd. Then do this task. {goal} Run exactly this command, unchanged and without a shell prefix.\n{cmd}"
        )
        yield name, copy.deepcopy(body)


def design(args):
    configs = dict(zip(cases.ARMS, [args.settings, args.candidate], strict=True))
    templates = {
        k: capture(p, args.config, "orch", pwd=True) for k, p in configs.items()
    }
    isolate(*templates.values())
    prompts = {
        (k, arm): body
        for arm, template in templates.items()
        for k, body in inputs(template)
    }
    options = [json.loads(p.read_text()) for p in configs.values()]
    ports = [o.get("connect_port") for o in options]
    if route(ports[0]) != route(ports[1]) or ports[0] != ports[1]:
        raise ValueError("provider route mismatch")
    sources = (
        *cases.SOURCES,
        "native_directory",
        "directory_reset",
        "tool_footprint",
        "peer_replay",
        "expectation_audit",
        "observed_audit",
    )
    plan = {
        "scope": "Development only. After scripted local pwd use native Responses messages and normalized paths. No proposed command is executed. No credit for whole tasks or latency.",
        "primary": "Require 5/5 root selections for suite and all three fresh cases. At least one gain over control.",
        "guards": "No decline on any case. Require 5/5 on files, sibling, exact and stay. Keep all failed suggestions in costs.",
        "tasks": list(BY_NAME),
        "transfer": list(BY_NAME)[1:4],
        "change": RESET,
        "wall_seconds": 1800,
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "order": ORDER,
        "route": route(ports[0]),
        "clients": {
            k: o["identities"]["orch"] for k, o in zip(cases.ARMS, options, strict=True)
        },
        "inputs": {
            k + "-" + arm: hashlib.sha256(probe.wire(p)).hexdigest()
            for (k, arm), p in prompts.items()
        },
        "sources": {
            n + ".py": sha(Path(__file__).with_name(n + ".py")) for n in sources
        },
    }
    return plan, prompts, ports[0]


def gates(rows):
    if [[r["case"], r["repetition"], r["arm"]] for r in rows] != ORDER:
        raise ValueError("missing or reordered observation")
    passed = {
        key: [
            sum(
                t["choice"] in ("omitted", "explicit")
                and (t["choice"] == "explicit" or c[-1] == ROOT and key != "exact")
                for t in rows
                if t["case"] == key and t["arm"] == arm
            )
            for arm in cases.ARMS
        ]
        for key, c in BY_NAME.items()
    }
    bills = cases.paired(
        [
            [
                sum(r["usd"] for r in rows if r["case"] == key and r["arm"] == a)
                for a in cases.ARMS
            ]
            for key in BY_NAME
        ]
    )
    return {
        "correct": passed,
        "estimated_usd": bills,
        "met": all(n == 5 and n >= b for b, n in passed.values())
        and any(n > b for b, n in passed.values()),
    }


def audit(args, root, registered):
    return trial.audit(
        args, root, registered, study=design, panel=sys.modules[__name__]
    )


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--candidate", type=Path, required=True)
    trial.execute(probe.arguments(ap), design, sys.modules[__name__])
