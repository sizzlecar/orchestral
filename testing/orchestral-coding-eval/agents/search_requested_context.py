"""Compare one subsequent proposal with a wider context on one recorded hit."""

import argparse
import hashlib
import json
import subprocess
from pathlib import Path

import poll_choice as probe
from a_replacement import attempt_dir
from action_trace import load
from exercise_receipts import read
from exercises import HERE, sha
from final_choice import exchange, scrub
from search_handoff import NAVIGATION
from tool_footprint import capture, sanitize, wire


def proposal(reply):
    calls = [
        [item["name"], json.loads(item["arguments"])]
        for item in reply["output"]
        if item["type"] == "function_call"
    ]
    return reply["status"], calls


def prompts_for(root, raw):
    record = root / "plan.json"
    plan = read(record)
    if sha(record) != NAVIGATION:
        raise ValueError("unexpected registration")
    folder = attempt_dir(root, plan, plan["order"][0])
    actions = load(folder, "orch", 1, expand_artifacts=False)
    last = actions[4]
    if (
        last.tool != "text_search"
        or last.args["context"] != 12
        or last.result["partial_reasons"] != ["context_limit"]
        or actions[5].start <= last.start
        or any(a.tool not in ("exec_command", "text_search") for a in actions[:5])
    ):
        raise ValueError("missing capped standalone hit")
    (hit,) = last.result["matches"]
    path = "core/orchestral-core/src/model_protocol.rs"
    if hit["path"] != path:
        raise ValueError("unexpected path")
    lines = (
        subprocess.check_output(
            ["git", "show", f"{plan['base']}:{path}"], cwd=HERE.parents[2]
        )
        .decode()
        .splitlines()
    )
    i = hit["line_number"] - 1
    if (
        hit["context_before"] != lines[i - 8 : i]
        or hit["context_after"] != lines[i + 1 : i + 9]
        or hit["preview"] != lines[i]
    ):
        raise ValueError("different source")
    wide = {
        **hit,
        "context_before": lines[i - 12 : i],
        "context_after": lines[i + 1 : i + 13],
    }
    result = {
        "root": last.result["root"],
        "completeness": "complete",
        "matches": [wide],
    }
    user = (folder / "turn-1/prompt.txt").read_text()
    history = [{"role": "user", "content": user}]
    for j, a in enumerate(actions[:4]):
        history.extend(exchange(j, a.tool, a.args, a.result))
    prompts = {}
    for key, view in [("cap", last.result), ("requested", result)]:
        prefix = history + list(exchange(4, last.tool, last.args, view))
        prompts["single", key] = {
            "model": probe.MODEL,
            "stream": False,
            "tools": raw["tools"],
            "input": [raw["input"][0], *scrub(prefix, str(root / "jobs/workspace"))],
        }
    return prompts, sha(folder / "meter/turn-1.jsonl")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--rotation", type=Path, required=True)
    args = probe.arguments(ap)
    opts = read(args.settings)
    port = opts.get("connect_port")
    raw = capture(args.settings, args.config, "orch")
    sanitize(raw, Path(opts["tools"]["pi"]).resolve().parents[2])
    prompts, meter = prompts_for(args.rotation, raw)
    plan = {
        "scope": "One subsequent proposal. Only the last result changes. Simulate 12 requested lines on either side of a unique match instead of 8. No actions executed or stage credit.",
        "primary": "Advance only if 5/5 requested-window responses propose a correct scoped edit as the sole call, more than the control, with fewer redundant source reads. Manually check arguments.",
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "route": probe.route(port),
        "driver": sha(Path(__file__)),
        "registration": NAVIGATION,
        "meter": meter,
        "binary": opts["identities"]["orch"]["sha256"],
        "order": [
            ["single", i + 1, arm]
            for i in range(5)
            for arm in ["cap", "requested"][:: 1 if i % 2 == 0 else -1]
        ],
        "requests": {
            a: hashlib.sha256(wire(body)).hexdigest()
            for (_, a), body in prompts.items()
        },
    }
    probe.execute(args, plan, prompts, proposal, "calls", connect_port=port)


if __name__ == "__main__":
    main()
