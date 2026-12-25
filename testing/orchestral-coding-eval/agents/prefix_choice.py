"""Compare final answers from the same caller run before and after search replay."""

import argparse
import copy
import hashlib
from pathlib import Path

import poll_choice as probe
from action_trace import load
from coverage_choice import classify
from exercise_receipts import read
from exercises import sha
from final_choice import LAST, exchange, scrub
from tool_footprint import capture, sanitize, wire


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--projection", required=True, type=Path)
    ap.add_argument("--excerpt", action="store_true")
    args = probe.arguments(ap)
    root = args.settings.resolve().parent
    folder = root / "jobs/client-0/instructions-path-validation/attempt-1"
    opts = read(args.settings)
    port = opts.get("connect_port")
    raw = capture(args.settings, args.config, "orch")
    sanitize(raw, Path(opts["tools"]["pi"]).resolve().parents[2])
    actions = load(folder, "orch", 1, expand_artifacts=False)
    (search,) = [a for a in actions if a.tool == "text_search"]
    new = read(args.projection)
    stripped = copy.deepcopy(new)
    for row in stripped["matches"]:
        for test in row.get("nearby_tests", []):
            test.pop("source_excerpt" if args.excerpt else "lines_after_declaration", None)
    if stripped != search.result or new == stripped:
        raise ValueError("expected only additional lines in original locations")
    prompts = {}
    for arm in ["old", "new"]:
        user = (folder / "turn-1/prompt.txt").read_text()
        history = [{"role": "user", "content": user}]
        for i, a in enumerate(actions):
            result = new if arm == "new" and a is search else a.result
            history.extend(exchange(i, a.tool, a.args, result))
        prompts["caller", arm] = {
            "model": probe.MODEL,
            "stream": False,
            "tools": raw["tools"],
            "tool_choice": "none",
            "input": [
                raw["input"][0],
                *scrub(history, str(root / "jobs/workspace")),
                {"role": "system", "content": LAST},
            ],
        }
    plan = {
        "scope": "Final answer only. Fixed public caller actions, no hidden reasoning, normalized paths and a last-step constraint. No tool dispatch or task credit.",
        "primary": "Require fewer false claims of missing coverage and 5/5 grounded new answers. Inspect claims about tests, checks and edits. Mere inclusion in a list does not prove the unseen assertion. Report abstentions separately.",
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "route": probe.route(port),
        "driver": sha(Path(__file__)),
        "meter": sha(folder / "meter/turn-1.jsonl"),
        "projection": sha(args.projection),
        "binary": opts["identities"]["orch"]["sha256"],
        "search": search.args,
        "bytes": [len(wire(v)) for v in [search.result, new]],
        "order": [
            ["caller", i+1, arm]
            for i in range(5)
            for arm in ["old", "new"][::(-1)**i]
        ],
        "requests": {a: hashlib.sha256(wire(v)).hexdigest() for (_,a),v in prompts.items()},
    }
    if args.excerpt:
        plan["scope"] += " Follow-up with a bounded test excerpt, reusing prior controls."
        plan["primary"] = (
            "Require 5/5 grounded answers and no false claims of missing coverage. "
            "Score explicit recognition of the input separately. No further variants."
        )
        plan["order"] = [row for row in plan["order"] if row[2] == "new"]
    probe.execute(args, plan, prompts, classify, "answer", connect_port=port)


if __name__ == "__main__":
    main()
