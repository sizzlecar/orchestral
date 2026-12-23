"""Trace the public D18 workspace option from initial observations to tested interfaces."""

import argparse
import json
import re
from collections import Counter
from pathlib import Path

import action_trace
import instruction_review
from exercise_receipts import read
from exercises import save, sha
from public_replay import schedule

REPORTS = Path(__file__).resolve().parents[1] / "reports"
ORIGINAL = REPORTS / "2026-12-23-d18-verification.json"
SUPPLEMENT = REPORTS / "2026-12-23-d18-supplement.json"
RESOLVE = "CliWorkspaceSet::resolve(options.cwd.as_deref(), &options.add_dirs)?"
EDITS = {"file_edit", "file_write", "apply_patch", "edit", "write"}


def text(arm, action):
    if action.error is not False:
        return ""
    result = action.result
    if action.tool == "read" and arm == "pi":
        return "\n".join(part.get("text", "") for part in result["content"])
    if action.tool in ("read", "bash", "grep"):
        return result["output"] or ""
    if action.tool in ("write_stdin", "exec_command"):
        return result.get("stdout", "")
    if action.tool == "file_read":
        return result.get("content", "")
    if action.tool == "text_search":
        return json.dumps(result.get("matches", []), ensure_ascii=False)
    return ""


def evidence(arm, actions):
    first = min(a.start for a in actions if a.tool in EDITS)
    earlier = [text(arm, a) for a in actions if a.end is not None and a.end < first]
    return {
        "option_name": any("add_dirs" in s for s in earlier),
        "existing_call": any(RESOLVE in s for s in earlier),
        "option_in_shell": any(
            "--add-dir" in (a.args.get("cmd") or a.args.get("command") or "")
            for a in actions
            if a.tool in ("exec_command", "bash")
        ),
    }


def observe(folder, arm):
    actions = action_trace.load(folder, arm, 1)
    if arm != "orch":
        return actions, sha(folder / "turn-1/stdout.txt")
    (path,) = (folder / "turn-1/sessions").rglob("session-*.json")
    # Resolve and validate the retained objects above, but exclude expanded
    # artifact bytes from the search for earlier observations.
    if sha(path) != read(folder / "meter/turn-1.session")["journal_sha256"]:
        raise ValueError("unbound journal")
    original = action_trace.decode(arm, read(path), 1)
    if [(a.tool, a.args) for a in actions] != [(a.tool, a.args) for a in original]:
        raise ValueError("inconsistent exchange sequence")
    return original, sha(path)


def overlap_checks(tests):
    return {
        layer: sorted(
            name
            for target, item in tests.items()
            if target.startswith(prefix) and item["complete"]
            for name in item["passed_names"]
            if re.search("overlap", name, re.IGNORECASE)
        )
        for layer, prefix in (("provider", "provider"), ("cli", "cli-"))
    }


def inspect(root, registration, continuation, primary, supplement):
    prior = instruction_review.review(
        root, registration, continuation, ORIGINAL, primary, supplement
    )
    if prior != read(SUPPLEMENT):
        raise ValueError(
            "different submitted tests, source selection or independent checks"
        )
    counts = {}
    rows = []
    for (order, folder, _), record in zip(
        schedule(root, registration, continuation, "D18"), prior["rows"], strict=True
    ):
        if (
            list(order) != record["order"]
            or sha(folder / "result.json") != record["result"]
        ):
            raise ValueError("unmatched attempt")
        actions, digest = observe(folder, order[2])
        flags = evidence(order[2], actions)
        key = sha(folder / "turn-1/delta.json")
        checks = overlap_checks(read(primary / key / "tests.json")["tests"])
        group = "empty" if record["workspace"]["input"] == "[]" else "forwarded"
        totals = counts.setdefault(group, Counter())
        totals.update(
            attempts=1,
            **flags,
            provider_named=bool(checks["provider"]),
            cli_named=bool(checks["cli"]),
            independent_overlap=record["overlap"],
        )
        rows.append(
            {
                "order": order,
                "source": digest,
                "workspace": group,
                "checks": checks,
                "evidence": flags,
            }
        )
    return {
        "scope": "D18 only. Completed tool results ending strictly before first dedicated edit proposal. Native output may differ from model context. Literal option in any submitted shell command, including unsuccessful commands. Names containing overlap from completed primary test targets only. No semantic scores or claim of causality.",
        "source": sha(Path(__file__)),
        "review": sha(SUPPLEMENT),
        "counts": counts,
        "rows": rows,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in (
        "root",
        "registration",
        "continuation",
        "primary",
        "supplement",
        "output",
    ):
        parser.add_argument(name, type=Path)
    options = vars(parser.parse_args())
    dest = options.pop("output")
    if dest.exists():
        parser.error("new output required")
    report = inspect(**options)
    save(dest, report)
    print(report["counts"])
