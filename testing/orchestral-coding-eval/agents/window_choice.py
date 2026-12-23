"""Compare a grouped observation override against native launch controls. No dispatch."""

import copy
import hashlib
import json
from pathlib import Path

import launch_choice as launch
import poll_choice as probe
from exercises import sha
from verification_choice import SYSTEM

ARMS = ("native", "grouped")
OVERRIDE = {
    "type": "object",
    "description": "Override the normal wait only for a specific deadline, background work or interaction.",
    "properties": {
        "until": {"type": "string", "enum": ["output", "completion"]},
        "max_ms": {"type": "integer", "minimum": 1},
    },
    "additionalProperties": False,
}


def request(case, arm, tools, system):
    body = launch.request(case, "implicit", tools, system)
    if arm == "grouped":
        (command,) = [t for t in body["tools"] if t["name"] == "exec_command"]
        props = command["parameters"]["properties"]
        del props["wait_mode"], props["yield_time_ms"]
        props["wait"] = OVERRIDE
        command["parameters"]["properties"] = dict(sorted(props.items()))
        command["description"] = command["description"].replace(
            launch.HINTS["implicit"], "Omit wait for normal foreground work."
        )
        (prior,) = [x for x in body["input"] if x.get("type") == "function_call"]
        args = json.loads(prior["arguments"])
        args["wait"] = {"max_ms": args.pop("yield_time_ms")}
        prior["arguments"] = probe.wire(args).decode()
    return body


def classify(data, arm):
    if arm == "native":
        return launch.explain(data)
    calls = [x for x in data.get("output", []) if x["type"] == "function_call"]
    if len(calls) != 1 or calls[0]["name"] != "exec_command":
        return "other", {"single_exec": False}
    invalid = ("other", {"invalid_wait": True})
    try:
        args = json.loads(calls[0]["arguments"])
    except (KeyError, TypeError, ValueError):
        return invalid
    if not isinstance(args, dict) or {"wait_mode", "yield_time_ms"}.intersection(args):
        return invalid
    window = args.pop("wait", {})
    if not isinstance(window, dict) or set(window) - {"until", "max_ms"}:
        return invalid
    if "until" in window:
        args["wait_mode"] = window["until"]
    if "max_ms" in window:
        args["yield_time_ms"] = window["max_ms"]
    normalized = copy.deepcopy(data)
    (action,) = [x for x in normalized["output"] if x["type"] == "function_call"]
    action["arguments"] = probe.wire(args).decode()
    return launch.explain(normalized)


def main():
    args = probe.arguments()
    tools, system = probe.schemas(args.settings, args.config, system_digest=SYSTEM)
    inputs = {
        (c[0], a): request(c, a, tools, system) for c in launch.CASES for a in ARMS
    }
    plan = {
        "scope": "Synthetic launch after one short directory observation. No command execution, production change or task credit.",
        "variable": "Launch override schema with matching description and prior wait encoding. Original system and polling tools held constant.",
        "primary": "Exact command with completion wait >=30s in four foreground cases. Require >=4 additional correct decisions out of 20 and >=16/20 total.",
        "guards": "Use the original independent action rubric. TTY output and explicit short non-TTY waits must each reach 9/10 and not regress. No invalid wait structures.",
        "arms": list(ARMS),
        "model": probe.MODEL,
        "output": probe.OUTPUT,
        "effort": "medium",
        "usd_cap": probe.CAP,
        "order": probe.schedule(launch.CASES, ARMS),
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
