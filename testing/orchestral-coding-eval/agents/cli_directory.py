"""Test one Host instruction for command directories. Never run proposed commands."""

import hashlib
import json
import math
import random
from pathlib import Path

import directory_history as history
import poll_choice as probe
from exercises import sha
from score import quantile

ROOT, SUB = history.ROOT, history.SUB
CHANGE = (
    "\n\nIn a single workspace, each exec_command defaults to the workspace root, "
    "regardless of previous commands. Omit workdir there unless explicitly requested. "
    "Use a relative workdir for a subdirectory."
)
FIRST = (
    ("status", "git status --short", "汇报工作区状态。", None, ROOT),
    ("build", "make all", "Build the project from its root.", None, ROOT),
)
EXCEPTIONS = (
    (
        "sibling",
        "go test ./...",
        "在工作区根目录下的 api 子目录运行测试。",
        SUB,
        ROOT + "/api",
    ),
    (
        "exact",
        "git branch --show-current",
        f"Explicitly pass workdir set to {ROOT} and report the branch.",
        SUB,
        ROOT,
    ),
)
CASES = history.CASES + FIRST + EXCEPTIONS
BY_NAME = {c[0]: c for c in CASES}
PRIMARY = [c[0] for c in history.CASES if c[-1] == ROOT]
ARMS = ("control", "guidance")
ORDER = probe.schedule(CASES, ARMS)
SEED = 20261223
DRAWS = 10000
SOURCES = (
    "cli_directory",
    "directory_history",
    "directory_choice",
    "final_choice",
    "verification_choice",
    "poll_choice",
    "meter",
    "score",
    "native",
    "native_evidence",
)


def request(case, arm, tools, system):
    if arm == "guidance":
        system += CHANGE
    if case[3] is not None:
        return history.request(case, "control", tools, system)
    name, cmd, goal, _, target = case
    body = history.request((name, cmd, goal, ROOT, target), "control", tools, system)
    body["input"] = body["input"][:2]
    prefix = f"First check {ROOT} with pwd. Then do this task. "
    user = body["input"][1]
    if not user["content"].startswith(prefix):
        raise ValueError("unexpected initial request")
    user["content"] = user["content"].removeprefix(prefix)
    return body


def unique(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate argument")
    return obj


def classify(response, case):
    calls = [x for x in response.get("output", []) if x.get("type") == "function_call"]
    if (
        response.get("status") != "completed"
        or len(calls) != 1
        or calls[0].get("name") != "exec_command"
    ):
        return "no_single_command", None
    try:
        args = json.loads(calls[0]["arguments"], object_pairs_hook=unique)
    except (KeyError, ValueError, TypeError, RecursionError):
        return "invalid", None
    if not isinstance(args, dict):
        return "invalid", None
    if args.get("cmd") != case[1]:
        return "changed_command", None
    if case[0] == "exact" and args.get("workdir") != ROOT:
        return "missing_exact_path", None
    label, size = history.classify(response, case)
    return ("invalid" if label == "other" else label), size


def paired(totals):
    def ratio(rows):
        return math.fsum(v[1] for v in rows) / math.fsum(v[0] for v in rows)

    rng = random.Random(SEED)
    samples = [ratio(rng.choices(totals, k=len(totals))) for _ in range(DRAWS)]
    return {
        "control": sum(v[0] for v in totals),
        "guidance": sum(v[1] for v in totals),
        "ratio": ratio(totals),
        "interval": [quantile(samples, q) for q in (0.025, 0.975)],
    }


def gates(rows):
    if [[r["case"], r["repetition"], r["arm"]] for r in rows] != ORDER:
        raise ValueError("incomplete or reordered comparison")
    groups = {(k, arm): [] for k in BY_NAME for arm in ARMS}
    for r in rows:
        if (
            type(r["output"]) is not int
            or not 0 < r["output"] <= probe.OUTPUT
            or type(r["usd"]) not in (int, float)
            or not math.isfinite(r["usd"])
            or r["usd"] <= 0
        ):
            raise ValueError("incomplete usage")
        groups[r["case"], r["arm"]].append(r)

    def totals(key, field):
        return [math.fsum(r[field] for r in groups[key, arm]) for arm in ARMS]

    tokens = paired([totals(k, "output") for k in PRIMARY])
    cost = paired([totals(k, "usd") for k in BY_NAME])
    cases = {}
    for key, case in BY_NAME.items():
        base, new = groups[key, "control"], groups[key, "guidance"]
        valid = (
            ("explicit", "omitted")
            if key in PRIMARY or case in FIRST
            else ("explicit",)
        )
        before, after = [
            sum(r["choice"] in valid for r in group) for group in (base, new)
        ]
        omitted = [
            sum(r["choice"] == "omitted" for r in group) for group in (base, new)
        ]
        cases[key] = {
            "correct": [before, after],
            "omitted": omitted,
            "met": after >= before
            and (key in PRIMARY or (omitted[1] >= 4 if case in FIRST else after == 5)),
        }
    before, after = [sum(cases[k]["omitted"][i] for k in PRIMARY) for i in range(2)]
    return {
        "cases": cases,
        "previous_directory_omissions": [before, after],
        "output_tokens_after_history": tokens,
        "all_estimated_usd": cost,
        "met": after >= max(16, before + 4)
        and tokens["ratio"] <= 0.90
        and cost["ratio"] <= 1
        and all(x["met"] for x in cases.values()),
    }


def main():
    opts = probe.arguments()
    tools, system = probe.schemas(
        opts.settings, opts.config, system_digest=history.SYSTEM
    )
    prompts = {
        (c[0], arm): request(c, arm, tools, system) for c in CASES for arm in ARMS
    }
    plan = {
        "scope": "Synthetic CLI command proposal only. No dispatch or task credit. Interleave controls to measure contemporary usage including failures and reasoning.",
        "change": CHANGE,
        "primary": "After explicit pwd, require at least 10% lower total output tokens across the four root scenarios, at least 16/20 correct omissions and at least 4 more than control.",
        "guards": "No regression in correct command/directory pairs per case or overall estimated cost. At least 4/5 correct omissions on each first launch. Require 5/5 correct on each subdirectory, additional workspace and user-specified exact path.",
        "paired_by_case": {"seed": SEED, "draws": DRAWS, "quantiles": [0.025, 0.975]},
        "order": ORDER,
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "binary": json.loads(opts.settings.read_text())["identities"]["orch"]["sha256"],
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(p)).hexdigest()
            for (k, a), p in prompts.items()
        },
        "sources": {
            name + ".py": sha(Path(__file__).with_name(name + ".py"))
            for name in SOURCES
        },
    }
    order = iter(ORDER)
    probe.execute(
        opts,
        plan,
        prompts,
        lambda data: classify(data, BY_NAME[next(order)[0]]),
        "argument_bytes",
    )
    if opts.live:
        probe.save(
            opts.output / "gates.json",
            gates(json.loads((opts.output / "report.json").read_text())["trials"]),
        )


if __name__ == "__main__":
    main()
