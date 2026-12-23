"""Complete the missing cells of the process-choice diagnostic, reusing existing calls."""

import hashlib
import json
from pathlib import Path

import poll_choice as probe
import process_choice as selection
from exercises import sha

FOREGROUND = (*selection.CASES[:4], *selection.EXTRA[:2])


def flip(body, arm):
    (prior,) = [m for m in body["input"] if m.get("type") == "function_call"]
    args = json.loads(prior["arguments"])
    if args.pop("yield_time_ms", None) == 1000:
        prior["name"] = "exec_command"
    else:
        args["yield_time_ms"] = 1000
        if arm == "separate":
            prior["name"] = selection.SESSION
    prior["arguments"] = probe.wire(args).decode()
    return body


def main():
    args = probe.arguments()
    tools, system = probe.schemas(
        args.settings, args.config, system_digest=selection.SYSTEM
    )
    initial = (
        Path(__file__).resolve().parents[1]
        / "reports"
        / "2026-12-23-process-choice.json"
    )
    prior = json.loads(initial.read_text())
    if len(prior["trials"]) != 120:
        raise ValueError("incomplete initial diagnostic")
    inputs = {}
    for c in FOREGROUND:
        for arm in selection.ARMS:
            body = selection.request(c, arm, tools, system)
            if (
                hashlib.sha256(probe.wire(body)).hexdigest()
                != prior["inputs"][c[0] + "-" + arm]
            ):
                raise ValueError("initial request changed")
            inputs[c[0], arm] = flip(body, arm)
    plan = {
        "scope": "Exploratory missing cells only. No rescore or tool dispatch. Time blocks differ, no causal claim.",
        "variable": "Same six commands and system. Switch prior directory inspection between defaults and 1000ms, with the corresponding session name.",
        "primary": "Report foreground choices separately by task, schema and prior inspection. Original decision and guardrails remain binding.",
        "reference": sha(initial),
        "arms": prior["arms"],
        "model": probe.MODEL,
        "output": probe.OUTPUT,
        "effort": "medium",
        "usd_cap": probe.CAP,
        "order": probe.schedule(FOREGROUND, selection.ARMS),
        "binary": json.loads(args.settings.read_text())["identities"]["orch"]["sha256"],
        "sources": {
            p.name: sha(p)
            for p in map(
                Path,
                (
                    __file__,
                    selection.__file__,
                    selection.launch.__file__,
                    probe.__file__,
                ),
            )
        },
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(v)).hexdigest()
            for (k, a), v in inputs.items()
        },
    }
    if plan["binary"] != prior["binary"] or any(
        plan["sources"][k] != v for k, v in prior["sources"].items()
    ):
        raise ValueError("original sources changed")
    schedule = iter(plan["order"])
    probe.execute(
        args,
        plan,
        inputs,
        lambda data: selection.classify(data, next(schedule)[2]),
        "observation",
    )


if __name__ == "__main__":
    main()
