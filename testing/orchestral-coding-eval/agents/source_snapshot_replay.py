"""Replay the observed first read from two public repairs, keeping the Host settings fixed."""

import json
import sys
from pathlib import Path

from action_trace import load
from exercises import HERE, sha
from explicit_source_probe import run
from repair_delivery_audit import REG, TASK, read

if not __debug__:
    raise RuntimeError("assertions required")
trial, original, old, new = map(Path, sys.argv[1:])
assert sha(trial / "plan.json") == REG
assert sha(old) == read(trial / "plan.json")["configs"]["orch"]["client"]["sha256"]
assert sha(original / "plan.json") == read(trial / "plan.json")["original"]
settings = trial / "jobs/agent-config.yaml"
primary = trial / "jobs/client-0" / TASK / "attempt-1"
tests = [(TASK, primary)]
variant = "restored-draft-extra-enter"
for d in sorted((original / "jobs/client-0" / variant).glob("attempt-*")):
    if any(
        a.tool == "file_read" and a.result.get("kind") == "artifact"
        for a in load(d, "orch", 1, expand_artifacts=False)
    ):
        tests.append((variant, d))
        break
assert len(tests) == 2
evidence = {
    "scope": "First read only. No changes to repository files, no live inference.",
    "scripts": {
        p: sha(HERE / p)
        for p in (
            "source_snapshot_replay.py",
            "explicit_source_probe.py",
            "archive_continuity.py",
            "action_trace.py",
        )
    },
    "settings": sha(settings),
    "old": sha(old),
    "new": sha(new),
    "cases": [],
}
for case, d in tests:
    (trace,) = [
        a
        for a in load(d, "orch", 1)
        if a.tool == "file_read"
        and a.args.get("limit") == 2000
        and len(a.result.get("content", "")) > 32000
    ][:1]
    path = trace.args["path"]
    assert trace.args == {"path": path, "limit": 2000} and trace.result["eof"]
    source = trace.result["content"]
    record = {
        "case": case,
        "input": sha(d / "result.json"),
        "bytes": len(source.encode()),
        "runs": [],
    }
    for i in range(5):
        for tag, cli in [("old", old), ("new", new)][:: (-1) ** i]:
            obs = run(cli, settings, path, source, None)
            assert obs["complete_text"] == obs["decision_function"]
            assert obs["complete_text"] == (tag == "new") != obs["artifact"], obs
            record["runs"].append(
                {
                    "which": tag,
                    "full": obs["complete_text"],
                    "artifact": obs["artifact"],
                    "view_bytes": obs["view_bytes"],
                }
            )
    evidence["cases"].append(record)
print(json.dumps(evidence, indent=2))
