"""Separate when to return from how to send input. Proposal study only."""

import json
from collections import Counter
from pathlib import Path

from stdin_choice import REPORT, control, digest, probe, replace_once, sha

GUIDANCE = (
    "Honor explicit timing. Otherwise wait for foreground commands on launch "
    "(yield_time_ms=60000, returns on exit). For background work return early "
    "with yield_time_ms alone. Returning early does not require stdin. "
    "Omit both input flags unless interaction is needed: tty=true for a terminal "
    "or stdin_open=true for later pipe input."
)

# New commands without a prior shell call, following the same four contracts.
# The final column selects an existing set of strict grading rules.
FRESH = (
    ("go", "go test ./...", "Run this command and tell me the final result.", "build"),
    ("repl", "lua -i", "用伪终端启动，先显示交互提示，别发送任何内容。", "tty"),
    ("preview", "./preview --local", "在后台启动，等 500 毫秒返回，不要交互。", "poll"),
    (
        "feeder",
        "python feed.py",
        "Keep a pipe open for input later. No terminal. Return after 700 ms without writing anything.",
        "reader",
    ),
)
ARMS = ("base", "timing")


def prompts_for(tools, system, reference):
    prompts = {}
    updated = replace_once(control.instruction(system), control.GUIDANCE, GUIDANCE)
    for case in control.CASES:
        name = case[0]
        if (
            digest(control.request(case, "base", tools, system))
            != reference["inputs"][name + "-base"]
        ):
            raise ValueError("changed control request")
        prompts[name, "timing"] = control.request(case, "base", tools, updated)
    for name, cmd, question, _ in FRESH:
        for arm, text in zip(ARMS, (system, updated), strict=True):
            req = control.request((name, cmd, question), "base", tools, text)
            req["input"] = [
                req["input"][0],
                {"role": "user", "content": f"{question}\n{cmd}"},
            ]
            prompts[name, arm] = req
    return prompts


def schedule():
    # Interleave the new controls within each repetition.
    cases = (*control.CASES, *FRESH)
    return [
        row
        for row in probe.schedule(cases, ARMS)
        if row[2] == "timing" or row[0] in {c[0] for c in FRESH}
    ]


def decide(data, name):
    for case in control.CASES:
        if case[0] == name:
            return control.classify(data, case)
    (fresh,) = [case for case in FRESH if case[0] == name]
    _, cmd, question, kind = fresh
    label, detail = control.classify(data, (kind, cmd, question))
    return (name if label == kind else "other"), detail


def gates(reference, trials):
    baseline = [r for r in reference["trials"] if r["arm"] == "base"]
    expected = probe.schedule(control.CASES, ("base",))
    for rows, order in ((baseline, expected), (trials, schedule())):
        if [[r["case"], r["repetition"], r["arm"]] for r in rows] != order or any(
            r["choice"] not in (r["case"], "other") for r in rows
        ):
            raise ValueError("unexpected trials or labels")
    passed = Counter(
        (r["arm"], r["case"]) for r in baseline + trials if r["choice"] == r["case"]
    )
    groups = [
        ("short_history", ["build", "bundle", "hash", "export"], 16, 4),
        ("default_history", ["lint", "index"], 9, 0),
        ("tty_pair", ["tty", "interactive"], 9, 0),
        ("background_pair", ["poll", "watch"], 9, 0),
        ("pipe_pair", ["pipe", "reader"], 9, 0),
        *((c[0], [c[0]], 4, 0) for c in (*control.TRANSFER, *FRESH)),
    ]
    result = {}
    for name, keys, minimum, delta in groups:
        base, timing = [sum(passed[arm, k] for k in keys) for arm in ARMS]
        result[name] = {
            "base": base,
            "timing": timing,
            "total": 5 * len(keys),
            "met": timing >= minimum and timing >= base + delta,
        }
    return result


def main():
    opts = probe.arguments()
    tools, system = probe.schemas(
        opts.settings, opts.config, system_digest=control.SYSTEM
    )
    reference = json.loads(REPORT.read_text())
    if (reference["model"], reference["effort"], reference["output"]) != (
        probe.MODEL,
        "medium",
        probe.OUTPUT,
    ):
        raise ValueError("changed model settings")
    prompts = prompts_for(tools, system, reference)
    order = schedule()
    plan = {
        "scope": "Proposal only. No command execution or task scores. Reuse 80 prior baseline decisions after matching all 16 inputs. Four new commands with no history compare both arms. Do not infer cost or latency gains.",
        "change": GUIDANCE,
        "primary": reference["primary"],
        "guards": reference["guards"]
        + " Also require each of four fresh cases >=4/5 with no regression.",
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
                    control.__file__,
                    control.history.__file__,
                    control.history.launch.__file__,
                    probe.__file__,
                    Path(__file__).with_name("stdin_choice.py"),
                ),
            )
        },
    }
    decisions = iter(order)
    probe.execute(
        opts,
        plan,
        prompts,
        lambda data: decide(data, next(decisions)[0]),
        "observation",
    )
    if opts.live:
        result = json.loads((opts.output / "report.json").read_text())
        probe.save(opts.output / "gates.json", gates(reference, result["trials"]))


if __name__ == "__main__":
    main()
