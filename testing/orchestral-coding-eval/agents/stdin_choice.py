"""Measure an exclusive stdin selector, reusing both recorded launch controls."""

import copy
import hashlib
import json
from pathlib import Path

import poll_choice as probe
import session_choice as control
from exercises import sha

REPORT = (
    Path(__file__).resolve().parents[1] / "reports" / "2026-12-23-session-choice.json"
)
STDIN = {
    "type": "string",
    "enum": ["closed", "pipe", "tty"],
    "description": "Default closed, including background jobs. Use pipe for later input or tty for a terminal.",
}
GUIDANCE = control.GUIDANCE.split("Omit both input flags")[0] + (
    "Use stdin to choose input and yield_time_ms to return early. "
    "Keep the command intact: the host handles background sessions and input redirection."
)


def replace_once(s, old, new):
    if s.count(old) != 1:
        raise ValueError("changed launch contract")
    return s.replace(old, new)


def selector(tools):
    result = copy.deepcopy(tools)
    (launch,) = [t for t in result if t["name"] == "exec_command"]
    (poll,) = [t for t in result if t["name"] == "write_stdin"]
    props = launch["parameters"]["properties"]
    if (
        "stdin" in props
        or props.pop("tty") != {"type": "boolean"}
        or props.pop("stdin_open")["type"] != "boolean"
    ):
        raise ValueError("unexpected input flags")
    props["stdin"] = STDIN
    launch["description"] = replace_once(
        launch["description"], "tty/controlled input", "tty/pipe"
    )
    poll["description"] = replace_once(
        poll["description"], "tty/stdin_open", "tty/pipe"
    )
    return result


def classify(data, case):
    calls = [a for a in data.get("output", []) if a["type"] == "function_call"]
    if (
        data.get("status") != "completed"
        or len(calls) != 1
        or calls[0].get("name") != "exec_command"
    ):
        return control.classify(data, case)
    try:
        args = json.loads(calls[0]["arguments"])
    except (TypeError, KeyError, ValueError):
        return "other", {"invalid": ["argument_json"]}
    if not isinstance(args, dict):
        return "other", {"invalid": ["argument_type"]}
    if {"tty", "stdin_open"}.intersection(args):
        return "other", {"invalid": ["obsolete_flags"]}
    explicit = "stdin" in args
    value = args.pop("stdin", "closed")
    if value not in STDIN["enum"]:
        return "other", {"invalid": ["stdin_selector"]}
    if value == "pipe":
        args["stdin_open"] = True
    if value == "tty":
        args["tty"] = True
    label, detail = control.check(case, args)
    return label, {**detail, "selector": value, "explicit": explicit}


def digest(body):
    return hashlib.sha256(probe.wire(body)).hexdigest()


def prepare(tools, system, record):
    variant = selector(tools)
    updated = replace_once(control.instruction(system), control.GUIDANCE, GUIDANCE)
    prompts = {}
    for case in control.CASES:
        key = case[0]
        for arm in control.ARMS:
            if (
                digest(control.request(case, arm, tools, system))
                != record["inputs"][key + "-" + arm]
            ):
                raise ValueError("control history changed")
        prompts[key, "selector"] = control.request(case, "base", variant, updated)
    return prompts


def main():
    opts = probe.arguments()
    tools, system = probe.schemas(
        opts.settings, opts.config, system_digest=control.SYSTEM
    )
    record = json.loads(REPORT.read_text())
    if (record["model"], record["output"], record["effort"]) != (
        probe.MODEL,
        probe.OUTPUT,
        "medium",
    ) or len(record["trials"]) != 160:
        raise ValueError("incomplete or incompatible control")
    prompts = prepare(tools, system, record)
    plan = {
        "scope": "Next proposal only with simulated exclusive input selection and corresponding instructions. Both previous arms reused, no new time comparison. No process execution or task score.",
        "primary": record["primary"],
        "guards": record["guards"],
        "comparison": "Against the original base arm. One stdin selector replaces both flags. Explicit closed and omission both select EOF. Report explicit use separately. Unknown flags and non-verbatim commands fail. Show previous prompt-only arm separately.",
        "selector": STDIN,
        "guidance": GUIDANCE,
        "prior": sha(REPORT),
        "model": probe.MODEL,
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "effort": "medium",
        "order": probe.schedule(control.CASES, ("selector",)),
        "binary": json.loads(opts.settings.read_text())["identities"]["orch"]["sha256"],
        "sources": {
            p.name: sha(p)
            for p in map(
                Path,
                (
                    __file__,
                    control.__file__,
                    control.history.__file__,
                    control.history.launch.__file__,
                    probe.__file__,
                ),
            )
        },
        "inputs": {k + "-" + a: digest(v) for (k, a), v in prompts.items()},
    }
    cases = {c[0]: c for c in control.CASES}
    order = iter(plan["order"])
    probe.execute(
        opts,
        plan,
        prompts,
        lambda data: classify(data, cases[next(order)[0]]),
        "observation",
    )


if __name__ == "__main__":
    main()
