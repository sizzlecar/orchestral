"""Partition post-edit fresh input by previous observed batch, including wait origins."""

import argparse
from collections import Counter, defaultdict
from pathlib import Path

import a_argument_costs
from action_trace import EDITS
from exercises import save, sha
from response_rounds import matched, read

PREFIX = Path(__file__).resolve().parents[1] / "reports/2026-12-24-a-input-sources.json"


def origin(action):
    if action.tool in EDITS:
        return "edit"
    if action.tool in ("exec_command", "bash"):
        words = (action.args.get("cmd") or action.args.get("command") or "").split()[:2]
        if words in (["cargo", "test"], ["cargo", "fmt"]):
            return "check"
        if words in (["git", "diff"], ["git", "status"]):
            return "git"
        return "shell"
    if action.tool in (
        "read",
        "file_read",
        "artifact_read",
        "grep",
        "text_search",
        "glob",
        "file_search",
    ):
        return "inspect"
    return "other"


def classify(batch, live):
    kinds = set()
    polling = bool(batch)
    for a in batch:
        if a.tool == "write_stdin":
            sid = a.args["session_id"]
            if sid not in live:
                raise ValueError("no matching launch")
            kinds.add(live[sid] if not a.args.get("chars") else "interactive")
            if a.result.get("alive") is False or type(a.result.get("exit_code")) is int:
                del live[sid]
        else:
            polling = False
            kind = origin(a)
            kinds.add(kind)
            if a.tool == "exec_command" and a.result.get("alive") is True:
                sid = a.result["session_id"]
                if sid in live:
                    raise ValueError("ambiguous live process")
                live[sid] = kind
    if not batch:
        return "no_tools"
    return ("wait:" if polling else "") + "+".join(sorted(kinds))


def after(records, actions):
    counts = Counter()
    edited = False
    prev = None
    live = {}
    for kind, row, batch in matched(records, actions):
        if edited:
            u = row["usage"]
            counts[prev] += (
                u["input_tokens"] - u["input_tokens_details"]["cached_tokens"]
            )
        prev = classify(batch, live)
        edited |= kind == "with_edit"
    return counts


def analyze(opts):
    plan, panel, _, attempts = a_argument_costs.admitted(opts)
    start = read(PREFIX)
    if start["mix"] != sha(opts.mix):
        raise ValueError("different panel")
    counts = {arm: defaultdict(Counter) for arm in plan["clients"]}
    for task, arm, _, records, actions in attempts:
        counts[arm][task].update(after(records, actions))
    for arm, tasks in counts.items():
        for task, t in panel["arms"][arm]["tasks"].items():
            expected = t["uncached"] - start["arms"][arm]["by_task"][task]["uncached"]
            if task not in tasks or sum(tasks[task].values()) != expected:
                raise ValueError("different post-edit total")
    return {
        "scope": "Public A. Fresh input after the first dedicated edit proposal per user turn. Group by preceding batch, labels are sets. check means commands beginning with cargo test or cargo fmt, git means leading git status/diff, including compound commands. wait marks stdin-only batches and uses launch categories for empty polls. Includes overhead and cache effects. Not attributable to one tool, proof of execution or avoidable charges.",
        "driver": sha(Path(__file__)),
        "prefix": sha(PREFIX),
        "panel": sha(opts.panel),
        "uncached": counts,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for key in (
        "root",
        "original",
        "output",
        "receipt",
        "index",
        "panel",
        "mix",
        "waits",
        "report",
    ):
        parser.add_argument(key, type=Path)
    opts = parser.parse_args()
    if opts.report.exists():
        parser.error("new output required")
    save(opts.report, analyze(opts))
