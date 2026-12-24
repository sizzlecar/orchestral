"""One edit argument shape on the wire. Grade bytes without executing proposals."""

import copy
import hashlib
import json
import signal
from collections import Counter

import edit_batch_choice as base
import poll_choice as probe
from exercises import HERE, save, sha
from expectation_choice import as_object
from observed_contract import SYSTEM

ARMS = ("current", "array")
CASES = base.CASES + (
    (
        "filter",
        "workers.rs",
        "Return inactive workers only. Preserve input order and do not change the active count.",
        """fn inactive(workers: &[Worker]) -> Vec<&Worker> {
    workers.iter().filter(|w| w.active).collect()
}

fn active_count(workers: &[Worker]) -> usize {
    workers.iter().filter(|w| w.active).count()
}
""",
        (("filter(|w| w.active).collect()", "filter(|w| !w.active).collect()"),),
    ),
    (
        "remove",
        "hosts.txt",
        "删除唯一的 legacy.internal 那一行。保留剩余主机的顺序和文件末尾换行。",
        "a.internal\nlegacy.internal\nb.internal\n",
        (("legacy.internal\n", ""),),
    ),
)
ORDER = probe.schedule(CASES, ARMS)
BY_NAME = {case[0]: case for case in CASES}
EXACT = {"batch", "single"}


def alternative(tools):
    candidate = copy.deepcopy(tools)
    (tool,) = [t for t in candidate if t["name"] == "file_edit"]
    schema = tool["parameters"]
    fields = schema["properties"]
    old = "Batch independent changes to one file in one edits array, or use top-level old_text/new_text for one change."
    if (
        old not in tool["description"]
        or schema["required"] != ["path"]
        or "oneOf" in schema
        or set(fields) != {"path", "old_text", "new_text", "edits"}
    ):
        raise ValueError("unexpected original wire schema")
    for key in ("old_text", "new_text"):
        if fields.pop(key) != fields["edits"]["items"]["properties"][key]:
            raise ValueError("different replacement limits")
    schema["required"] = ["path", "edits"]
    tool["description"] = tool["description"].replace(
        old,
        "Use one edits array for all independent changes to one file, even for one change.",
    )
    return candidate


def grade(proposal, key, arm):
    calls = proposal["output"]
    extra = {"tools": [c["name"] for c in calls], "status": proposal["status"]}
    if len(calls) == 1 and calls[0]["name"] == "file_edit":
        try:
            args = json.loads(calls[0]["arguments"], object_pairs_hook=as_object)
        except (ValueError, TypeError):
            return "invalid", extra
        if (
            not isinstance(args, dict)
            or "workspace" in args
            or (arm == "array" and "edits" not in args)
        ):
            return "invalid", extra
    label, details = base.grade(proposal, BY_NAME[key])
    return label, {**details, **extra}


def gates(rows):
    if [[r["case"], r["repetition"], r["arm"]] for r in rows] != ORDER:
        raise ValueError("incomplete order")
    scores = {}
    for arm in ARMS:
        count = Counter()
        for r in rows:
            if r["arm"] != arm:
                continue
            multi = r["case"] in [x[0] for x in CASES[:4]]
            good = r["choice"] in EXACT
            count.update(
                usd=r["usd"],
                output=r["output"],
                batch=int(multi and r["choice"] == "batch"),
                multi=int(multi and good),
                controls=int(not multi and good),
            )
            count[r["case"]] += int(good)
        scores[arm] = dict(count)
    a, b = scores.values()
    checks = {
        "multi": b["multi"] >= 16,
        "gain": b["batch"] >= a["batch"] + 4,
        "no_regression": all(b[k] >= a[k] for k in BY_NAME),
        "controls": b["controls"] == 20,
        "cost": b["usd"] <= 1.05 * a["usd"],
    }
    return {"scores": scores, "checks": checks, "met": all(checks.values())}


def design(args):
    tools, system = probe.schemas(args.settings, args.config, system_digest=SYSTEM)
    schemas = dict(zip(ARMS, (tools, alternative(tools)), strict=True))
    requests = {
        (case[0], arm): base.request(case, system, schema)
        for case in CASES
        for arm, schema in schemas.items()
    }
    plan = {
        "scope": "Development only. One synthetic complete file read, then first proposed action. Change only file_edit wire shape and corresponding help. No tool execution or task credit.",
        "primary": "First four multi-location cases require >=16/20 byte-exact single calls and gain >=4 exact multi-item batches. No case loses exact calls, all 20 controls exact. Total USD ratio <=1.05. Original snapshot, unique non-overlapping matches only.",
        "binary": json.loads(args.settings.read_text())["identities"]["orch"]["sha256"],
        "system": SYSTEM,
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "wall_seconds": 1200,
        "max_requests": len(ORDER),
        "order": ORDER,
        "sources": {
            p: sha(HERE / p)
            for p in (
                "array_schema.py",
                "edit_batch_choice.py",
                "edit_groups.py",
                "poll_choice.py",
                "meter.py",
                "final_choice.py",
                "expectation_choice.py",
                "observed_contract.py",
            )
        },
        "inputs": {
            key + "-" + arm: hashlib.sha256(probe.wire(body)).hexdigest()
            for (key, arm), body in requests.items()
        },
    }
    return plan, requests


def main():
    args = probe.arguments()
    plan, requests = design(args)
    sequence = iter(ORDER)

    def decision(data):
        key, rep, arm = next(sequence)
        proposal = {
            "id": data["id"],
            "status": data["status"],
            "output": [
                {k: c.get(k) for k in ("name", "type", "arguments")}
                for c in data["output"]
                if c.get("type") == "function_call"
            ],
        }
        save(args.output / f"{key}-{rep}-{arm}" / "proposal.json", proposal)
        return grade(proposal, key, arm)

    signal.alarm(plan["wall_seconds"])
    try:
        probe.execute(args, plan, requests, decision, "detail")
    finally:
        signal.alarm(0)
    if args.live:
        save(
            args.output / "gates.json",
            gates(json.loads((args.output / "report.json").read_text())["trials"]),
        )


if __name__ == "__main__":
    main()
