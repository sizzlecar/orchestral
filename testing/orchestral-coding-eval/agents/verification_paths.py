"""Trace the first verification decision in retained public budget repairs."""

import json
import re
import sys
from collections import Counter
from pathlib import Path

from a_campaign import SUITE
from a_source_ranges import returned
from action_trace import load
from exercise_receipts import read
from exercises import save, sha
from response_rounds import matched
from score import calls_in_order
from verification_sensitivity import BASE, CLI, CROSS

TARGET = "apps/orchestral-cli/tests/agent_live_e2e/project_instructions.rs"
NAME = CLI.split("::")[-1]
TEST = re.compile(r"(?<![\w-])cargo\s+test\b")
PACKAGE = re.compile(r"-p\s+orchestral-cli\b")


def observations(action, arm):
    if action.error or action.result.get("kind") == "artifact":
        return set()
    text = returned(action, arm)
    fields = set()
    details = json.dumps(action.result, ensure_ascii=False)
    if TARGET in details:
        fields.add("path")
    if NAME in details:
        fields.add("name")
    if action.tool == "text_search" and NAME in details and "nearby_test" in details:
        fields.add("nearby")
    example = "cargo test -p orchestral-cli --test agent_live_e2e"
    if example in text:
        fields.add("example")
    elif example in details:
        fields.add("other_example")
    if (
        NAME in text
        and '"规则".repeat(32)' in text
        and '"max_bytes": 16' in text
        and '.contains("project_instructions.max_bytes")' in text
    ):
        fields.add("body")
    return fields


def decisions(turns, arm):
    seen = {}
    proposal = []
    for t, batches in enumerate(turns, 1):
        for step, (_, _, batch) in enumerate(batches, 1):
            for action in batch:
                if action.tool not in ("exec_command", "bash"):
                    continue
                cmd = action.args.get("cmd", action.args.get("command", ""))
                if TEST.search(cmd):
                    proposal.append(
                        {
                            "at": [t, step],
                            "cli": bool(PACKAGE.search(cmd)),
                            "filtered": NAME in cmd,
                            "prior": sorted(seen),
                        }
                    )
            for action in batch:
                for feature in observations(action, arm):
                    seen.setdefault(feature, [t, step])
    # Include attempts that never selected a downstream test. Their cutoff
    # is the end of the transcript, so this is descriptive, not causal.
    cli = next((x for x in proposal if x["cli"]), None)
    return {
        "before_cli_or_end": cli["prior"] if cli else sorted(seen),
        "first": proposal[0] if proposal else None,
        "cli": cli,
    }


def analyze(folder, arm):
    rounds = []
    for i in (1, 2):
        calls = calls_in_order(folder / f"meter/turn-{i}.jsonl")
        if any("reserved_usd" in r and "calls" not in r for r in calls):
            return {"gap": "unresolved request"}
        actions = load(folder, arm, i, expand_artifacts=False)
        try:
            rounds.append(list(matched(calls, actions)))
        except ValueError as e:
            if str(e) != "incomplete or inconsistent tool observations":
                raise
            return {"gap": "unmatched calls"}
    return decisions(rounds, arm)


def main(roots):
    rows = []
    ids = set()
    for path in roots:
        jobs = path / "jobs"
        for client in sorted(jobs.glob("client-*")) or [jobs]:
            report = read(client / "report.json")
            name = report["agent"]["name"]
            arm = "orch" if name == "baseline" else name
            cfg = report["execution"]
            if (
                report["suite_digest"] != SUITE
                or report["base_commit"] != BASE
                or report["agent"]["model"] != "gpt-6-luna"
                or not cfg["warm_dependencies"]
                or cfg["agent_timeout_secs_per_turn"] != 165
            ):
                raise ValueError("different public contract")
            for attempt in report["attempts"]:
                if attempt["task"] != CROSS:
                    continue
                folder = client / CROSS / f"attempt-{attempt['repetition']}"
                manifest = read(folder / "meter/manifest.json")
                if (
                    manifest["client"] != arm
                    or manifest["model"] != "gpt-6-luna"
                    or manifest["reasoning"] != "medium"
                    or manifest["limits"] != [12, 2048]
                    or read(folder / "result.json") != attempt
                ):
                    raise ValueError("changed attempt")
                key = sha(folder / "meter/manifest.json")
                if key in ids:
                    raise ValueError("duplicate session")
                ids.add(key)
                rows.append(
                    {
                        "arm": arm,
                        "client": name,
                        "binary": manifest["binary"]["sha256"],
                        "report": sha(client / "report.json"),
                        "manifest": key,
                        "repetition": attempt["repetition"],
                        "status": attempt["status"],
                        **analyze(folder, arm),
                    }
                )
    return {
        "scope": "Historical public A task only. Multiple client versions. Only earlier rounds count. Without a CLI proposal use the whole attempt. Tool results excluding expanded artifacts, not proof of attention, causal effect, successful execution or release score.",
        "base": BASE,
        "task": CROSS,
        "suite": SUITE,
        "driver": sha(Path(__file__)),
        "model": "gpt-6-luna",
        "statuses": dict(Counter(r["status"] for r in rows)),
        "rows": rows,
    }


if __name__ == "__main__":
    save(
        Path(sys.argv[2]),
        main([Path(x) for x in Path(sys.argv[1]).read_text().splitlines()]),
    )
