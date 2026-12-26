"""Check feature, test and documentation coverage at each packaged CLI edit."""

import json
import subprocess
import sys
import tempfile
from pathlib import Path

from action_trace import load
from exercise_receipts import read
from exercises import HERE, save, sha, snapshot
from idle_apply import apply
from idle_input import REPORT
from idle_trial import TASK, prepare
from response_rounds import matched
from score import calls_in_order

TRIAL = REPORT.with_name("2026-12-26-idle-candidate.json")


def review(root, cli, config, python):
    record = read(TRIAL)
    plan = record["plan"]
    folder = root / "candidate"
    assert (
        sha(root / "plan.json") == record["identity"]
        and read(root / "plan.json") == plan
    )
    assert sha(cli) == plan["cli"]["sha256"] and sha(config) == plan["config"]
    assert sha(folder / "result.json") == record["result"]
    assert sha(folder / "meter/turn-2.session") == record["session"][1]
    log = folder / "meter/turn-2.jsonl"
    turn = record["turns"][1]
    assert sha(log) == turn["meter"] and not turn["time_ns"]["overlap_excess"]
    actions = load(folder, "orch", 2, expand_artifacts=False)
    batches = matched(calls_in_order(log), actions)
    elapsed = 0
    steps = []
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp).resolve() / "workspace"
        prepare(TASK, work)
        initial = read(folder / "initial.json")
        assert snapshot(work)[0] == initial
        for (phase, row, acts), info in zip(batches, turn["batches"], strict=True):
            assert phase == info["phase"] and row["index"] == info["index"]
            elapsed += info["upstream_ns"]
            if phase != "with_edit":
                continue
            assert all(a.error is False for a in acts)
            result = apply(
                cli, config, work, [{"name": a.tool, "arguments": a.args} for a in acts]
            )
            assert result["applied"]
            code = "from idle_coverage import coverage;from pathlib import Path;import sys,json;print(json.dumps(coverage(Path(sys.argv[1]))))"
            raw = subprocess.check_output(
                [python, "-B", "-c", code, work], cwd=HERE, timeout=110
            )
            steps.append(
                {
                    "index": row["index"],
                    "upstream_ns_to_batch": elapsed,
                    "changes": {key: sha(work / key) for key in result["files"]},
                    "coverage": json.loads(raw),
                }
            )
        delta = folder / "turn-2/delta.json"
        assert sha(delta) == turn["delta"]
        final = snapshot(work)[0]
        changed = {k: v["sha256"] for k, v in final.items() if v != initial.get(k)}
        assert changed == {k: v["sha256"] for k, v in read(delta).items()}
        assert steps[-1]["coverage"]["checks"] == record["replay"]["checks"]
    return {
        "scope": "Reconstructed intermediate states only. Accumulated upstream time through each edit excludes tool execution and process gaps. Tests were applied offline, independent of the measured run.",
        "source": sha(TRIAL),
        "drivers": {
            f: sha(HERE / f)
            for f in [
                "idle_apply.py",
                "idle_candidate_steps.py",
                "idle_coverage.py",
                "response_rounds.py",
            ]
        },
        "interpreter": sha(python.resolve()),
        "steps": steps,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    root, cli, config, python, out = map(Path, sys.argv[1:])
    save(out, review(root, cli, config, python))
