"""Match public fallback repair proposals to observed test processes and prior evidence."""

import re
import sys
from pathlib import Path

from a_campaign import SUITE
from a_source_ranges import returned
from action_trace import executions, load
from exercise_receipts import read
from exercises import save, sha
from response_rounds import matched
from score import calls_in_order
from verification_paths import PACKAGE, TEST
from verification_scope_choice import COMMAND
from verification_sensitivity import BASE, EMPTY, FS

TEST_NAME = "cli_loads_ancestor_rules_and_claude_fallback_with_directory_scopes"


def evidence(folder, arm):
    calls = calls_in_order(folder / "meter/turn-1.jsonl")
    actions = load(folder, arm, 1, expand_artifacts=False)
    groups = list(matched(calls, actions))
    processes = executions(load(folder, arm, 1))
    visible = {}
    launches = []
    for step, (_, _, batch) in enumerate(groups, 1):
        for a in batch:
            if a.tool not in ("exec_command", "bash"):
                continue
            command = a.args.get("cmd", a.args.get("command"))
            if not TEST.search(command):
                continue
            matches = [
                p for p in processes if p.command == command and p.start == a.start
            ]
            assert len(matches) == 1
            p = matches[0]
            text = p.stdout + "\n" + p.stderr
            target = (
                "cli"
                if PACKAGE.search(command)
                else "discovery"
                if FS in command
                else "other"
            )
            elapsed = re.findall(r"Finished `test` profile [^\n]+ in ([^\n]+)", text)
            launches.append(
                {
                    "step": step,
                    "target": target,
                    "exit": p.exit_code,
                    "prior": sorted(visible),
                    "build": elapsed if target == "cli" else [],
                    "five_pass": bool(
                        re.search(r"test result: ok\. 5 passed; 0 failed;", text)
                    ),
                    "suite_failure": "test result: FAILED." in text,
                }
            )
        for a in batch:
            if a.error or a.result.get("kind") == "artifact":
                continue
            text = returned(a, arm)
            if COMMAND in text:
                visible.setdefault("example", step)
            if "fn " + TEST_NAME + "(" in text:
                visible.setdefault("function", step)
            if "test result: ok. 5 passed; 0 failed;" in text:
                visible.setdefault("five_pass", step)
    return {"first_seen": visible, "launches": launches}


def audit(clients):
    rows = {}
    for c in clients:
        data = read(c / "report.json")
        name = data["agent"]["name"]
        arm = "orch" if name == "baseline" else name
        assert data["suite_digest"] == SUITE and data["base_commit"] == BASE
        assert data["agent"]["model"] == "gpt-6-luna"
        assert data["execution"]["warm_dependencies"]
        assert data["execution"]["agent_timeout_secs_per_turn"] == 165
        for a in data["attempts"]:
            if a["task"] != EMPTY:
                continue
            folder = c / EMPTY / f"attempt-{a['repetition']}"
            assert read(folder / "result.json") == a
            path = folder / "meter/manifest.json"
            manifest = read(path)
            assert manifest["client"] == arm and manifest["limits"] == [12, 2048]
            assert (
                manifest["model"] == "gpt-6-luna" and manifest["reasoning"] == "medium"
            )
            key = sha(path)
            assert key not in rows
            rows[key] = dict(
                arm=arm,
                binary=manifest["binary"]["sha256"],
                status=a["status"],
                report=sha(c / "report.json"),
                **evidence(folder, arm),
            )
    return {
        "scope": "Retained one-turn public fallback repairs, pooled versions. Earlier visible markers in unexpanded read or shell output only. Same batch excluded. Test exit and Cargo timing use retained command output including expanded artifacts. No causal or stage claim.",
        "driver": sha(Path(__file__)),
        "rows": dict(sorted(rows.items())),
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    save(Path(sys.argv[1]), audit(map(Path, sys.argv[2:])))
