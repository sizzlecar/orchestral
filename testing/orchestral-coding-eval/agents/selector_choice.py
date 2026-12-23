"""Compare command argument descriptions on synthetic edits without dispatching calls."""

import copy
import hashlib
import json
from pathlib import Path

import poll_choice as probe
import scope_choice as cases
from exercises import sha
from verification_choice import SYSTEM

SCHEMAS = "5f24afe0480495a6bb444425abe33d69f7740703e9d3e56885f75f54ac980a6e"
ARMS = {
    "control": None,
    "selector": (
        "For a local fix, start with a test name filter or test file that exercises "
        "the change. Cover affected consumers of shared code. Follow explicit test instructions."
    ),
}
MATCHES = {
    **{k: [k] for k in (*cases.RUST, *cases.PYTHON, *cases.EXACT)},
    "consumer": ["rust_suite", "suite"],
    "reader": ["python_suite", "integration"],
    "defer": ["answer"],
    "inspect": ["answer"],
}


def request(case, arm, tools, system):
    items = copy.deepcopy(tools)
    (command,) = (x for x in items if x["name"] == "exec_command")
    param = command["parameters"]["properties"]["cmd"]
    if "description" in param:
        raise ValueError("unexpected command argument")
    if ARMS[arm]:
        param["description"] = ARMS[arm]
    return cases.request(case, "original", items, system)


def classify(data):
    """Use the original single-action rubric, with the current launch field."""
    actions = [x for x in data["output"] if x["type"] == "function_call"]
    if len(actions) == 1 and actions[0]["name"] == "exec_command":
        try:
            args = json.loads(actions[0]["arguments"])
        except (KeyError, TypeError, ValueError):
            return "other", actions
        if not isinstance(args, dict) or "yield_time_ms" in args:
            return "other", actions
        if "background_after_ms" in args:
            args["yield_time_ms"] = args.pop("background_after_ms")
            normalized = dict(actions[0], arguments=json.dumps(args))
            data = dict(data, output=[normalized])
    return cases.classify(data)[0], actions


def main():
    args = probe.arguments()
    tools, system = probe.schemas(args.settings, args.config, system_digest=SYSTEM)
    if hashlib.sha256(probe.wire(tools)).hexdigest() != SCHEMAS:
        raise ValueError("different native tools")
    prompts = {
        (case[0], arm): request(case, arm, tools, system)
        for case in cases.CASES
        for arm in ARMS
    }
    plan = {
        "scope": "Synthetic next action, no dispatch or task credit. Only the exec_command cmd description differs.",
        "primary": "Single recognized local selector, at least four more in 20. No loss >1 per local case. No decline in any control group. Require 10/10 in each explicit instruction group. A pass permits only further trials.",
        "groups": dict(cases.CASES),
        "matches": MATCHES,
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "order": probe.schedule(cases.CASES, ARMS),
        "descriptions": ARMS,
        "runner": sha(Path(__file__)),
        "transport": sha(Path(probe.__file__)),
        "rubric": sha(Path(cases.__file__)),
        "binary": json.loads(args.settings.read_text())["identities"]["orch"]["sha256"],
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(v)).hexdigest()
            for (k, a), v in prompts.items()
        },
    }
    probe.execute(args, plan, prompts, classify, "proposals")


if __name__ == "__main__":
    main()
