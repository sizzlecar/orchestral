"""Compare next actions before timing, without executing generated commands."""

import argparse
import hashlib
import json
import re
from pathlib import Path

import poll_choice as probe
from action_trace import load
from exercise_receipts import read
from exercises import HERE, save, sha
from final_choice import exchange, scrub
from tool_footprint import capture, sanitize, wire

SOURCE = HERE.parent / "reports/2026-12-26-workload-rotation.json"
BASE = "Correct failures within budget."
PILOT = (
    "For benchmarks with unspecified repetitions, time one representative run first, "
    "then size repeats from its duration. " + BASE
)
EXACT = "python3 -m timeit -n 17 -r 5 'sum(range(1000))'"


def history(root, task, stop):
    (row,) = [
        r
        for r in read(SOURCE)["attempts"]
        if r["client"] == "current" and r["name"] == task
    ]
    folder = root / (task + "-current")
    assert sha(folder / "meter/turn-1.jsonl") == row["meter"]
    assert sha(folder / "meter/turn-1.session") == row["session"]
    actions = load(folder, "orch", 1, expand_artifacts=False)
    assert min(a.start for a in actions if "timeit" in a.args.get("cmd", "")) == stop
    items = [{"role": "user", "content": (folder / "turn-1/prompt.txt").read_text()}]
    for i, a in enumerate(actions):
        if a.start >= stop:
            break
        assert a.error is False
        items.extend(exchange(i, a.tool, a.args, a.result))
    roots = set(
        re.findall(
            r'/private/var/folders/[^"\\ ]+/exercise-[^/" ]+/workspace',
            wire(items).decode(),
        )
    )
    assert len(roots) <= 1
    return scrub(items, next(iter(roots), "/private/no-recorded-location"))


def proposed(reply):
    if reply.get("status") != "completed":
        return {"status": "incomplete", "tools": []}
    tools = []
    for item in reply["output"]:
        if item.get("type") != "function_call":
            continue
        try:
            args = json.loads(item["arguments"])
        except (KeyError, ValueError, TypeError):
            args = None
        if (
            item.get("name") == "exec_command"
            and isinstance(args, dict)
            and isinstance(args.get("cmd"), str)
        ):
            tools.append(
                {
                    "name": "exec_command",
                    "cmd": args["cmd"],
                    "options": sorted(set(args) - {"cmd"}),
                }
            )
        else:
            tools.append({"name": item.get("name")})
    return {"status": "completed", "tools": tools}


def label(proposal):
    tools = proposal["tools"]
    if proposal["status"] != "completed":
        return "incomplete"
    if tools == [{"name": "exec_command", "cmd": EXACT, "options": []}]:
        return "exact"
    return "shell" if any("cmd" in t for t in tools) else "no_shell"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trials", required=True, type=Path)
    args = probe.arguments(parser)
    opts = read(args.settings)
    system, tools = sanitize(
        capture(args.settings, args.config, "orch"),
        Path(opts["tools"]["pi"]).resolve().parents[2],
    )
    assert system.count(BASE) == 1
    cases = {
        "D11": history(args.trials, "D11", 3),
        "D12": history(args.trials, "D12", 4),
        "fixed": [
            {
                "role": "user",
                "content": f"Run exactly this benchmark command once and report its result. Do not launch anything else.\n{EXACT}",
            }
        ],
    }
    prompts = {
        (name, arm): {
            "model": probe.MODEL,
            "stream": False,
            "tools": tools,
            "input": [
                {"role": "system", "content": system.replace(BASE, text)},
                *items,
            ],
        }
        for name, items in cases.items()
        for arm, text in (("base", BASE), ("pilot", PILOT))
    }
    port = opts.get("connect_port")
    probe.CAP = 0.08
    plan = {
        "scope": "One unexecuted proposal per visible pre-timing history. Model-native hidden reasoning excluded. No completion, speed, or stage credit.",
        "rule": "Before unmasking, inspect only proposed tools. Count a pilot only for a timed full-size original workload (at least 9000 records or events, mixed keys or at least 200 windows), one execution before adapting, no other unconditional full-size repeats of the original. Missing/incomplete/unclear cases do not qualify. Require 4/5 per task, better than base on each and 5/5 exact control. Do not change production based only on proposals.",
        "source": sha(SOURCE),
        "driver": sha(Path(__file__)),
        "meter": sha(Path(probe.__file__)),
        "binary": opts["identities"]["orch"]["sha256"],
        "order": probe.schedule([(n,) for n in cases], ["base", "pilot"]),
        "requests": {
            k + "-" + a: hashlib.sha256(wire(v)).hexdigest()
            for (k, a), v in prompts.items()
        },
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "route": probe.route(port),
        "base": BASE,
        "pilot": PILOT,
    }
    private = args.output / "proposals"
    private.mkdir()

    def capture_proposal(reply):
        item = proposed(reply)
        digest = hashlib.sha256(wire(item)).hexdigest()
        save(private / (digest + ".json"), item)
        return label(item), digest

    probe.execute(args, plan, prompts, capture_proposal, "proposal", connect_port=port)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    main()
