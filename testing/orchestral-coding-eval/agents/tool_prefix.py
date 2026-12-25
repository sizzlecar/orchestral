"""Check whether adding a tool invalidates an already cached conversation prefix."""

import argparse
import hashlib
from pathlib import Path

import poll_choice as probe
from exercise_receipts import read
from exercises import sha
from tool_footprint import capture, request, sanitize, score, wire


def schedule(text, tools, expanded):
    if [t["name"] for t in expanded[-1:]] != ["write_stdin"] or expanded[:-1] != tools:
        raise ValueError("expected append-only process tool change")
    order, prompts = [], {}
    for i in range(1, 6):
        case = f"prefix{i}"
        seed = request(text, tools)
        # Independent prefixes, same trailing conversation and response instruction.
        body = (
            f"Document {i} for tool cache test. "
            + "sample text for measuring repeated input. " * 1600
        )
        seed["input"][1]["content"] = body + "Reply only OK."
        follow = [
            *seed["input"],
            {"role": "assistant", "content": "OK"},
            {"role": "user", "content": "Reply only OK."},
        ]
        prompts[case, "seed"] = seed
        prompts[case, "same"] = {**seed, "input": follow}
        prompts[case, "append"] = {**seed, "input": follow, "tools": expanded}
        arms = ["same", "append"] if i % 2 else ["append", "same"]
        order.extend([[case, i, a] for a in ["seed", *arms]])
    return order, prompts


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--expanded", type=Path, required=True)
    args = probe.arguments(ap)
    opts = read(args.settings)
    port = opts.get("connect_port")
    pi_path = Path(opts["tools"]["pi"]).resolve().parents[2]
    small = capture(args.settings, args.config, "orch")
    big = capture(args.expanded, args.config, "orch")
    text, tools = sanitize(small, pi_path)
    if big != {**small, "tools": big["tools"]} or len(tools) != 8:
        raise ValueError("unexpected baseline")
    order, prompts = schedule(text, tools, big["tools"])
    plan = {
        "scope": "Synthetic continuation, same user text, no tool calls. Seed with eight tools, compare same eight vs append write_stdin. Alternate continuation order. No task or universal pricing claim.",
        "primary": "Flag lost reuse only if all five stable continuations hit at least 90% of seed tokens and all five changed continuations hit less than 10% of seed tokens.",
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "route": probe.route(port),
        "driver": sha(Path(__file__)),
        "binaries": [
            read(p)["identities"]["orch"]["sha256"]
            for p in (args.settings, args.expanded)
        ],
        "order": order,
        "requests": {
            f"{case}-{a}": hashlib.sha256(wire(body)).hexdigest()
            for (case, a), body in prompts.items()
        },
    }
    probe.execute(args, plan, prompts, score, "details", connect_port=port)


if __name__ == "__main__":
    main()
