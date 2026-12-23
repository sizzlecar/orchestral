"""Measure a foreground shell with opt-in process sessions. Never dispatch proposals."""

import copy
import json
from pathlib import Path

import timing_choice as prior
from stdin_choice import REPORT, control, digest, probe, replace_once, sha

DEFAULT = "Wait for exit (up to 60s). Omit session for foreground work. Use write_stdin for a returned session_id."
SESSION = {
    "type": "object",
    "description": "Only for background jobs, explicit early return or interaction. Keep cmd unchanged.",
    "required": ["kind"],
    "properties": {
        "kind": {
            "type": "string",
            "enum": ["background", "tty", "pipe"],
            "description": "background closes stdin. tty opens a terminal. pipe keeps stdin open for later input.",
        },
        "return_after_ms": {
            "type": "integer",
            "minimum": 1,
            "description": "Return a live session after this delay if still running.",
        },
    },
    "additionalProperties": False,
}


def adapt(body):
    body = copy.deepcopy(body)
    for tool in body["tools"]:
        if tool["name"] == "write_stdin":
            tool["description"] = replace_once(
                tool["description"], "tty/stdin_open", "tty/pipe"
            )
        if tool["name"] != "exec_command":
            continue
        tool["description"] = replace_once(
            tool["description"],
            control.history.DEFAULTS + " Poll session_id with write_stdin until exit.",
            DEFAULT,
        )
        props = tool["parameters"]["properties"]
        for k in control.history.SUBSET:
            del props[k]
        props["session"] = SESSION
        tool["parameters"]["properties"] = dict(sorted(props.items()))
    for item in body["input"]:
        if item.get("type") == "function_call":
            args = json.loads(item["arguments"])
            if "yield_time_ms" in args:
                args["session"] = {
                    "kind": "background",
                    "return_after_ms": args.pop("yield_time_ms"),
                }
            item["arguments"] = probe.wire(args).decode()
    return body


def decide(data, name, arm):
    if arm == "base":
        return prior.decide(data, name)
    invalid = ("other", {"invalid": ["launch"]})
    calls = [a for a in data.get("output", []) if a["type"] == "function_call"]
    if len(calls) != 1 or calls[0].get("name") != "exec_command":
        return invalid
    try:
        args = json.loads(calls[0]["arguments"])
    except (ValueError, KeyError, TypeError):
        return invalid
    if not isinstance(args, dict) or control.history.SUBSET.intersection(args):
        return invalid
    if "session" in args:
        session = args.pop("session")
        if (
            not isinstance(session, dict)
            or set(session) - {"kind", "return_after_ms"}
            or session.get("kind") not in ("tty", "pipe", "background")
        ):
            return invalid
        if session["kind"] == "tty":
            args["tty"] = True
        elif session["kind"] == "pipe":
            args["stdin_open"] = True
        elif name not in (*control.BACKGROUND, "preview"):
            return invalid
        args["yield_time_ms"] = session.get(
            "return_after_ms", 1000 if session["kind"] == "background" else 10000
        )
    return prior.decide(
        {**data, "output": [{**calls[0], "arguments": probe.wire(args).decode()}]}, name
    )


def main():
    opts = probe.arguments()
    tools, system = probe.schemas(
        opts.settings, opts.config, system_digest=control.SYSTEM
    )
    ref = json.loads(REPORT.read_text())
    if (ref["model"], ref["effort"], ref["output"]) != (
        probe.MODEL,
        "medium",
        probe.OUTPUT,
    ):
        raise ValueError("changed model")
    prompts = prior.prompts_for(tools, system, ref)
    for (name, arm), req in prompts.items():
        if arm == "timing":
            req["input"][0]["content"] = replace_once(
                req["input"][0]["content"], prior.GUIDANCE + " ", ""
            )
            if (
                name + "-base" in ref["inputs"]
                and digest(req) != ref["inputs"][name + "-base"]
            ):
                raise ValueError("different baseline")
            prompts[name, arm] = adapt(req)
    order = prior.schedule()
    plan = {
        "scope": "Single proposal only. timing arm means opt-in sessions. Same strict timing study controls and order. No execution or release credit.",
        "change": [DEFAULT, SESSION],
        "primary": ref["primary"],
        "guards": ref["guards"]
        + " Fresh cases each >=4/5 without regression. No foreground session.",
        "prior": sha(REPORT),
        "order": order,
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "binary": json.loads(opts.settings.read_text())["identities"]["orch"]["sha256"],
        "inputs": {k + "-" + a: digest(req) for (k, a), req in prompts.items()},
        "sources": {
            p.name: sha(p)
            for p in map(
                Path,
                (
                    __file__,
                    prior.__file__,
                    control.__file__,
                    control.history.__file__,
                    control.history.launch.__file__,
                    probe.__file__,
                    Path(__file__).with_name("stdin_choice.py"),
                ),
            )
        },
    }

    def score(data):
        name, _, arm = next(decisions)
        return decide(data, name, arm)

    decisions = iter(order)
    probe.execute(opts, plan, prompts, score, "observation")
    if opts.live:
        report = json.loads((opts.output / "report.json").read_text())
        probe.save(opts.output / "gates.json", prior.gates(ref, report["trials"]))


if __name__ == "__main__":
    main()
