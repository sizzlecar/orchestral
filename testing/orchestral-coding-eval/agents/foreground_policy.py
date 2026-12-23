"""Isolate a foreground-by-default system rule on the registered session schema."""

import json
from pathlib import Path

from foreground_choice import (
    REPORT,
    adapt,
    control,
    decide,
    digest,
    prior,
    probe,
    replace_once,
    sha,
)

GUIDANCE = "Run commands in the foreground with cmd alone. Omit session unless background work, early return or interaction is requested. For those, select background (closed stdin), tty (terminal) or pipe (later input)."
SOURCE = REPORT.with_name("2026-12-24-foreground-plan.json")


def main():
    opts = probe.arguments()
    tools, system = probe.schemas(
        opts.settings, opts.config, system_digest=control.SYSTEM
    )
    ref = json.loads(REPORT.read_text())
    plan = json.loads(SOURCE.read_text())
    if sha(REPORT) != plan["prior"] or plan["order"] != prior.schedule():
        raise ValueError("inconsistent base")
    prompts = {}
    for (name, arm), req in prior.prompts_for(tools, system, ref).items():
        if arm != "timing":
            continue
        req = adapt(req)
        before = replace_once(req["input"][0]["content"], prior.GUIDANCE + " ", "")
        req["input"][0]["content"] = before
        if digest(req) != plan["inputs"][name + "-timing"]:
            raise ValueError("changed control")
        req["input"][0]["content"] = replace_once(
            before, "Inspect before editing.", GUIDANCE + " Inspect before editing."
        )
        prompts[name, arm] = req
    order = [row for row in plan["order"] if row[2] == "timing"]
    plan.update(
        scope="Only system guidance changes from the session schema arm. Retain its baseline, fresh controls, order and gates. Single-step proposals only.",
        schema_plan=sha(SOURCE),
        guidance=GUIDANCE,
        order=order,
        inputs={k + "-" + a: digest(req) for (k, a), req in prompts.items()},
    )
    for f in [Path(__file__), Path(__file__).with_name("foreground_choice.py")]:
        plan["sources"][f.name] = sha(f)
    decisions = iter(order)
    probe.execute(
        opts,
        plan,
        prompts,
        lambda data: decide(data, next(decisions)[0], "timing"),
        "observation",
    )


def gates(first, second):
    if (
        first["order"] != prior.schedule()
        or [[r["case"], r["repetition"], r["arm"]] for r in first["trials"]]
        != first["order"]
    ):
        raise ValueError("unpaired control")
    rows = iter(second["trials"])
    combined = [r if r["arm"] == "base" else next(rows) for r in first["trials"]]
    if next(rows, None) is not None:
        raise ValueError("extra trials")
    return prior.gates(json.loads(REPORT.read_text()), combined)


if __name__ == "__main__":
    main()
