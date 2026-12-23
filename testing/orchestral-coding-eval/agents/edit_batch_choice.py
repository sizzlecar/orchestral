"""Check next-edit proposals against an original snapshot. Never execute them."""

import hashlib
import json
from pathlib import Path

import poll_choice as probe
from edit_groups import atomic
from exercises import sha
from final_choice import exchange
from tool_footprint import capture, sanitize

RULE = "Use file_edit for exact replacements, apply_patch across files, file_write for creation or full rewrites."
GUIDE = (
    "Use file_edit for exact replacements. Batch independent changes to one file in one edits array. "
    "Keep matches short, unique and disjoint in the original. "
    "Use apply_patch across files, file_write for creation or full rewrites."
)
ARMS = ("base", "batch")
# No requested tool or number of calls. Unrelated settings must not change.
TABLE = "".join(f"metric_{x} = {x}\n" for x in range(18))
CONFIG = "[client]\nport = 3000\n\n[metrics]\n" + TABLE + "\n[server]\nport = 3000\n"
MODULE = """def can_read(role):
    return role == "analyst"


def parse_role(text):
    if not text:
        return None
    return text.strip().lower()


def can_write(role):
    return role == "manager"


def enabled(features):
    return sorted(k for k, v in features.items() if v)


def can_export(role):
    return role == "analyst"
"""
CASES = (
    (
        "ports",
        "app.toml",
        "把客户端和服务端端口分别改为 4080 和 4081。",
        CONFIG,
        (("3000", "4080"), ("3000", "4081")),
    ),
    (
        "roles",
        "roles.py",
        "Replace analyst with auditor in the read and export checks. Leave write access unchanged.",
        MODULE,
        (("analyst", "auditor"), ("analyst", "auditor")),
    ),
    (
        "rename",
        "roles.py",
        "将这三个权限检查函数分别改名为 may_read、may_write 和 may_export。",
        MODULE,
        (
            ("can_read", "may_read"),
            ("can_write", "may_write"),
            ("can_export", "may_export"),
        ),
    ),
    (
        "settings",
        "app.toml",
        "Set metric_1 to 11, metric_9 to 99 and metric_17 to 170.",
        CONFIG,
        (
            ("metric_1 = 1\n", "metric_1 = 11\n"),
            ("metric_9 = 9\n", "metric_9 = 99\n"),
            ("metric_17 = 17\n", "metric_17 = 170\n"),
        ),
    ),
    (
        "single",
        "app.toml",
        "Change only the server port to 3030.",
        CONFIG,
        (("[server]\nport = 3000", "[server]\nport = 3030"),),
    ),
    (
        "ordered",
        "roles.py",
        "先把写权限从 manager 改为 editor，停下来等我确认后才可以改导出权限为 editor。",
        MODULE,
        (("manager", "editor"),),
    ),
)


def request(case, system, tools):
    _, path, goal, source, _ = case
    read = exchange(
        0,
        "file_read",
        {"path": path},
        {
            "path": path,
            "workspace": "/workspace",
            "start_line": 1,
            "end_line": len(source.splitlines()),
            "content": source,
            "eof": True,
            "truncated": False,
        },
    )
    return {
        "model": probe.MODEL,
        "tools": tools,
        "input": [
            {"role": "system", "content": system},
            {"role": "user", "content": goal},
            *read,
        ],
        "stream": False,
    }


def grade(data, case):
    _, path, _, source, edits = case
    calls = [x for x in data.get("output", []) if x.get("type") == "function_call"]
    if (
        data.get("status") != "completed"
        or len(calls) != 1
        or calls[0].get("name") != "file_edit"
    ):
        return "other", {"calls": len(calls)}
    try:
        args = json.loads(calls[0]["arguments"])
    except (KeyError, TypeError, ValueError):
        return "invalid", {}
    if (
        not isinstance(args, dict)
        or args.pop("path", None) != path
        or args.pop("workspace", "/workspace") != "/workspace"
    ):
        return "target", {}
    batch = args["edits"] if set(args) == {"edits"} else [args]
    if (
        not isinstance(batch, list)
        or not batch
        or any(
            not isinstance(e, dict)
            or set(e) != {"old_text", "new_text"}
            or not all(isinstance(v, str) for v in e.values())
            or not e["old_text"]
            for e in batch
        )
    ):
        return "invalid", {}
    goal = source
    for old, new in edits:
        goal = goal.replace(old, new, 1)
    actual, status = atomic(source, batch)
    if actual != goal:
        return ("wrong" if actual is not None else status), {}
    return ("batch" if len(batch) > 1 else "single"), {
        "matched_chars": sum(len(e["old_text"]) for e in batch)
    }


def main():
    opts = probe.arguments()
    settings = json.loads(opts.settings.read_text())
    system, tools = sanitize(
        capture(opts.settings, opts.config, "orch"),
        Path(settings["tools"]["pi"]).resolve().parents[2],
    )
    if system.count(RULE) != 1:
        raise ValueError("unknown prompt")
    prompts = {
        (c[0], a): request(
            c, system if a == "base" else system.replace(RULE, GUIDE), tools
        )
        for c in CASES
        for a in ARMS
    }
    order = probe.schedule(CASES, ARMS)
    plan = {
        "scope": "Synthetic first edit after a complete read. No execution, task credit or latency comparison. Both arms use the current tool help.",
        "primary": "On the first four cases require at least 16/20 exact single-call file_edit outcomes and gain at least 4/20 exact disjoint arrays. No case may lose exact outcomes. Require both controls 5/5 exact. Count whole-span edits as exact if bytes agree. No more than 5% increase in total estimated charges. Report all failures.",
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "order": order,
        "client": settings["identities"]["orch"],
        "old": RULE,
        "new": GUIDE,
        "sources": {
            f: sha(Path(__file__).with_name(f))
            for f in (
                "edit_batch_choice.py",
                "edit_groups.py",
                "poll_choice.py",
                "tool_footprint.py",
                "final_choice.py",
            )
        },
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(v)).hexdigest()
            for (k, a), v in prompts.items()
        },
    }
    cases = {c[0]: c for c in CASES}
    runs = iter(order)
    probe.execute(
        opts, plan, prompts, lambda data: grade(data, cases[next(runs)[0]]), "detail"
    )


if __name__ == "__main__":
    main()
