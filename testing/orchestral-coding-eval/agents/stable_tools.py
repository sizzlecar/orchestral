"""Compare fixed tool sets on identical inputs. Never execute returned actions."""

import argparse
import hashlib
from pathlib import Path

import poll_choice as probe
import workspace_help
from exercise_receipts import read
from exercises import sha
from tool_footprint import capture, request, sanitize, score, strip_docs, wire
from workspace_help import CASES, grade

ARMS = ("original", "compact")
SAMPLE = ("continue", "dirs", "literal", "replace", "page", "find")


def pair(old, new, config):
    prompts = {}
    for name, settings in zip(ARMS, (old, new), strict=True):
        opts = read(settings)
        binary = Path(opts["tools"]["orch"])
        if sha(binary) != opts["identities"]["orch"]["sha256"]:
            raise ValueError("different binary")
        prompts[name] = request(
            *sanitize(
                capture(settings, config, "orch"),
                Path(opts["tools"]["pi"]).resolve().parents[2],
            )
        )
    if (
        strip_docs(prompts["original"]) != strip_docs(prompts["compact"])
        or len(prompts["compact"]["tools"]) != 10
    ):
        raise ValueError("structural change")
    return prompts


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--candidate", type=Path, required=True)
    ap.add_argument("--choices", type=Path)
    args = probe.arguments(ap)
    port = read(args.settings).get("connect_port")
    messages = pair(args.settings, args.candidate, args.config)
    scope = "Two reversed fixed OK sweeps. Compare all input including cached. Require at least 10% fewer input tokens in both sweeps."
    prompts = {("fixed", a): v for a, v in messages.items()}
    order = [
        ["fixed", i + 1, a] for i in range(2) for a in ARMS[:: 1 if i == 0 else -1]
    ]
    decision = score
    if args.choices:
        ref = read(args.choices)
        if len(ref["trials"]) != 4 or ref["driver"] != sha(Path(__file__)):
            raise ValueError("missing size check")
        for arm, body in messages.items():
            if hashlib.sha256(wire(body)).hexdigest() != ref["prompts"]["fixed-" + arm]:
                raise ValueError("changed prompts")
        scope = "One proposal per arm per selected workspace case. Screen exact arguments including defaults. No dispatch. Require all candidate selections and arguments correct to advance."
        prompts = {}
        order = []
        cases = {v[0]: v for v in CASES}
        for i, key in enumerate(SAMPLE):
            for arm in ARMS[:: 1 if i % 2 == 0 else -1]:
                body = messages[arm]
                prompt = {
                    k: v for k, v in body.items() if k not in ("tool_choice", "input")
                }
                prompt["input"] = [
                    body["input"][0],
                    {"role": "user", "content": cases[key][1]},
                ]
                prompts[key, arm] = prompt
                order.append([key, 1, arm])

        def decision(data):
            key = order[decision.index][0]
            decision.index += 1
            verdict, why = grade(data, cases[key])
            return verdict, {
                **why,
                "calls": [
                    [v["name"], v["arguments"]]
                    for v in data["output"]
                    if v["type"] == "function_call"
                ],
            }

        decision.index = 0
    plan = {
        "scope": scope,
        "driver": sha(Path(__file__)),
        "cases": sha(Path(workspace_help.__file__)) if args.choices else None,
        "order": order,
        "route": probe.route(port),
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "binaries": [
            read(p)["identities"]["orch"] for p in (args.settings, args.candidate)
        ],
        "tool_bytes": {a: len(wire(body["tools"])) for a, body in messages.items()},
        "prompts": {
            "-".join(k): hashlib.sha256(wire(v)).hexdigest() for k, v in prompts.items()
        },
    }
    probe.execute(args, plan, prompts, decision, "detail", connect_port=port)


if __name__ == "__main__":
    main()
