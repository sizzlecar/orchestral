"""Check single-file edit proposals on chained expressions without running them."""

import copy
import hashlib
import json
import signal
from collections import Counter
from pathlib import Path

import array_schema
import edit_batch_choice
import poll_choice as probe
from array_audit import exact_result
from exercise_receipts import read
from exercises import HERE, save, sha
from expectation_audit import check_study
from meter import digest, user_text
from observed_audit import unique
from tool_footprint import capture, sanitize

TARGETS = (
    (
        "limit",
        "backlog.rs",
        "Cap the backlog at the configured maximum instead of forcing it to be at least that large. Preserve the rest.",
        """fn backlog(requests: usize, maximum: usize) -> usize {
    requests.saturating_sub(1).max(maximum)
}
""",
        ((".max(maximum)", ".min(maximum)"),),
    ),
    (
        "priority",
        "routes.ts",
        "Use the first matching route instead of the last. Leave the fallback unchanged.",
        "const selected = routes.filter(matches).at(-1) ?? fallback;\n",
        ((".at(-1)", ".at(0)"),),
    ),
    (
        "padding",
        "labels.py",
        "只去掉标签尾部的空白，保留开头空白。转换为小写的逻辑不要改。",
        "def label(raw):\n    return raw.strip().lower()\n",
        ((".strip()", ".rstrip()"),),
    ),
    (
        "suffix",
        "styles.css",
        "将工具栏内的类选择器 .waiting 改成 .pending，不改变下面的全局规则。",
        ".toolbar .waiting { opacity: .6; }\n.waiting { opacity: .8; }\n",
        ((".toolbar .waiting", ".toolbar .pending"),),
    ),
)
CONTROLS = tuple(
    c for c in array_schema.CASES if c[0] in {"ports", "settings", "ordered", "remove"}
)
CASES = {c[0]: c for c in TARGETS + CONTROLS}
ARMS = ("current", "array", "strict")
ORDER = [
    [name, rep + 1, ARMS[(i + rep + j) % 3]]
    for rep in range(5)
    for i, name in enumerate(CASES)
    for j in range(3)
]


def variants(tools):
    array = array_schema.alternative(tools)
    strict = copy.deepcopy(array)
    (edit,) = [t for t in strict if t["name"] == "file_edit"]
    if edit["strict"] is not False:
        raise ValueError("unexpected default")
    edit["strict"] = True
    return dict(zip(ARMS, (tools, array, strict), strict=True))


def design(args):
    opts = read(args.settings)
    system, tools = sanitize(
        capture(args.settings, args.config, "orch"),
        Path(opts["tools"]["pi"]).resolve().parents[2],
    )
    bodies = {}
    for arm, variant in variants(tools).items():
        for name, case in CASES.items():
            body = edit_batch_choice.request(case, system, variant)
            bodies[name, arm] = body
    plan = {
        "scope": "Development only. Synthetic single file observations. No dispatch, task score or release credit. The field strict differs only between the two array variants.",
        "primary": "Correct final bytes in one advertised file_edit call. Require a reproduced malformed current call on chained expressions, at least 18/20 exact on these four tasks, no decline per task against current, all controls exact, no schema violations and cost at most 1.05x current. Report array vs strict separately.",
        "cases": list(CASES),
        "controls": [c[0] for c in CONTROLS],
        "binary": opts["identities"]["orch"]["sha256"],
        "sources": {
            f: sha(HERE / f)
            for f in (
                "strict_edit.py",
                "array_schema.py",
                "array_audit.py",
                "observed_audit.py",
                "poll_choice.py",
                "native.py",
                "tool_footprint.py",
                "edit_batch_choice.py",
                "edit_groups.py",
                "final_choice.py",
                "meter.py",
                "expectation_audit.py",
            )
        },
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "max_requests": len(ORDER),
        "usd_cap": probe.CAP,
        "wall_seconds": 1200,
        "order": ORDER,
        "inputs": {
            f"{k}-{a}": hashlib.sha256(probe.wire(b)).hexdigest()
            for (k, a), b in bodies.items()
        },
    }
    return plan, bodies


def valid_edit(raw, arm):
    try:
        args = json.loads(raw, object_pairs_hook=unique)
    except (ValueError, TypeError):
        return False
    if not isinstance(args, dict):
        return False
    path = args.pop("path", None)
    if not isinstance(path, str) or not path:
        return False
    if set(args) == {"edits"}:
        edits = args["edits"]
    elif arm == "current":
        edits = [args]
    else:
        return False
    return not (
        not isinstance(edits, list)
        or not edits
        or any(
            not isinstance(e, dict)
            or set(e) != {"old_text", "new_text"}
            or not e["old_text"]
            or any(not isinstance(v, str) or len(v) > 8388608 for v in e.values())
            for e in edits
        )
    )


def classify(proposal, name, arm):
    calls = proposal["output"]
    edits = [c for c in calls if c["name"] == "file_edit"]
    if any(not valid_edit(c["arguments"], arm) for c in edits):
        return "invalid"
    if proposal["status"] != "completed" or len(calls) != 1 or len(edits) != 1:
        return "other"
    return "exact" if exact_result(proposal, CASES[name], arm) else "wrong"


def gates(trials):
    if (
        any(r["choice"] not in {"invalid", "exact", "wrong", "other"} for r in trials)
        or [[r["case"], r["repetition"], r["arm"]] for r in trials] != ORDER
    ):
        raise ValueError("changed or missing trials")
    stats = {a: Counter() for a in ARMS}
    for t in trials:
        c = stats[t["arm"]]
        control = t["case"] in {case[0] for case in CONTROLS}
        exact = t["choice"] == "exact"
        c[t["choice"]] += 1
        c.update(
            usd=t["usd"],
            output=t["output"],
            controls=int(control and exact),
            targets=int(not control and exact),
            malformed_targets=int(not control and t["choice"] == "invalid"),
        )
        c[t["case"]] += int(exact)
    cur = stats["current"]
    checks = {}
    for arm in ARMS[1:]:
        c = stats[arm]
        checks[arm] = {
            "reproduced": cur["malformed_targets"] > 0,
            "targets": c["targets"] >= 18,
            "controls": c["controls"] == 20,
            "all_cases": all(c[name] >= cur[name] for name in CASES),
            "valid": c["invalid"] == 0,
            "cost": c["usd"] <= cur["usd"] * 1.05,
        }
    return {
        "scores": stats,
        "checks": checks,
        "met": {k: all(v.values()) for k, v in checks.items()},
    }


def audit(args, root, registration):
    plan, bodies = design(args)
    elapsed = (root / "report.json").stat().st_mtime_ns - (
        root / "plan.json"
    ).stat().st_mtime_ns
    if (
        plan != read(registration)
        or plan != read(root / "plan.json")
        or not 0 < elapsed <= plan["wall_seconds"] * 10**9
    ):
        raise ValueError("unmatched registration or deadline")
    hashes = {}

    def verify(folder, trial, row):
        path = folder / "proposal.json"
        observed = json.loads(path.read_text(), object_pairs_hook=unique)
        key, arm = trial["case"], trial["arm"]
        body = bodies[key, arm]
        if (
            row["requested_model"] != plan["model"]
            or row["index"] != 1
            or row["streamed"]
            or trial["output"] > plan["output"]
            or row["request_bytes"] != len(probe.wire(body))
            or row["user_digests"] != [digest(s) for s in user_text(body)]
            or observed["id"] != row["response_id"]
            or observed["status"] != row["status"]
            or [c["name"] for c in observed["output"]] != row["calls"]
            or any(c["type"] != "function_call" for c in observed["output"])
            or classify(observed, key, arm) != trial["choice"]
        ):
            raise ValueError("unconfirmed decision")
        hashes[folder.name] = sha(path)

    result = check_study(root, registration, gates, verify)
    return {
        "registration": sha(registration),
        "proposals": hashes,
        "result": result,
        "report": sha(root / "report.json"),
        "scope": plan["scope"],
    }


def main():
    args = probe.arguments()
    plan, prompts = design(args)
    sequence = iter(ORDER)

    def decide(data):
        key, rep, arm = next(sequence)
        proposal = {
            "id": data["id"],
            "status": data["status"],
            "output": [
                {k: c.get(k) for k in ("type", "name", "arguments")}
                for c in data["output"]
                if c.get("type") == "function_call"
            ],
        }
        save(args.output / f"{key}-{rep}-{arm}" / "proposal.json", proposal)
        return classify(proposal, key, arm), {}

    signal.alarm(plan["wall_seconds"])
    try:
        probe.execute(args, plan, prompts, decide, "detail")
    finally:
        signal.alarm(0)
    if args.live:
        save(
            args.output / "gates.json",
            gates(read(args.output / "report.json")["trials"]),
        )


if __name__ == "__main__":
    main()
