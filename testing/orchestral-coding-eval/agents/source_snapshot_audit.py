"""Validate the two selected native release repairs and reconstruct individual observations."""

import hashlib
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from a_campaign import CATALOG, STAGE_CATALOG, SUITE
from a_receipts import ObservationReview, read, validated_reports
from action_trace import EDITS, executions, load
from exercises import HERE, save, sha
from meter import digest
from native import cargo_profile
from native_evidence import final_text, ledger_check
from response_rounds import matched
from score import calls_in_order, collect, read_lines

REG = "dd27f151a3961e96b3bacec17e51312f1ef89b9c3e27815a55864d81463db38e"


def observation(d, i):
    log = d / f"meter/turn-{i}.jsonl"
    raw = calls_in_order(log)
    steps = load(d, "orch", i, expand_artifacts=False)
    paid = [r for r in raw if "reserved_usd" in r]
    batches = []
    for _, r, actions in matched(raw, steps):
        reads = []
        for a in actions:
            if a.tool == "file_read":
                text = a.result.get("content", "")
                reads.append(
                    {
                        "limit": a.args.get("limit"),
                        "offset": a.args.get("offset", 1),
                        "artifact": a.result.get("kind") == "artifact",
                        "bytes": len(text.encode()),
                        "eof": a.result.get("eof"),
                        "sha": digest(text) if text else None,
                    }
                )
        batches.append(
            {
                "request": r["index"],
                "tools": [a.tool for a in actions],
                "edit": any(a.tool in EDITS for a in actions),
                "reads": reads,
            }
        )
    answer = final_text("orch", (d / f"turn-{i}/stdout.txt").read_text())
    return {
        "request_ms": sum(r["ms"] for r in paid),
        "requests": len(paid),
        "batches": batches,
        "commands": [
            {
                "command": digest(c.command),
                "exit": c.exit_code,
                "summaries": [
                    line
                    for line in (c.stdout + "\n" + c.stderr).splitlines()
                    if line.startswith("test result: ") and len(line) < 180
                ],
                "complete": c.complete_output,
            }
            for c in executions(load(d, "orch", i))
        ],
        "answer": digest(answer) if answer else None,
        "meter": sha(log),
        "prompt": sha(d / f"turn-{i}/prompt.txt"),
    }


def audit(root, package, jobs):
    assert sha(root / "plan.json") == REG
    spec = read(root / "plan.json")
    assert sha(root / "launch.py") == spec["driver"]
    assert spec["catalog"] == STAGE_CATALOG == sha(CATALOG) and spec["suite"] == SUITE
    assert all(sha(HERE / n) == h for n, h in spec["sources"].items())
    cfg = spec["configs"]["orch"]
    assert cfg["settings"] == sha(root / "orch.settings.json") and cfg["config"] == sha(
        root / "orch.json"
    )
    source = read(package / "results/verified.json")
    assert source["revision"] == spec["revision"] and source[
        "executable_sha256"
    ] == cfg["client"]["sha256"] == sha(
        package / source["archive"].removesuffix(".tar.gz") / "orchestral"
    )
    tools = read(root / "orch.settings.json")["tools"]
    plan = {
        **spec,
        "clients": {"orch": cfg["client"]},
        "native_step_limits": {"orch": cfg["steps"]},
        "native": spec["sources"],
        "wall_seconds": spec["wall"],
        "effort": spec["reasoning"],
        "client_cargo_sha256": hashlib.sha256(
            cargo_profile(tools.get("macos_sdk"))
        ).hexdigest(),
    }
    tasks = {t["id"]: t for t in read(CATALOG)["tasks"] if t["id"] in plan["tasks"]}
    # Suite::select filters the pinned catalog in its original order.
    assert sorted(tasks) == sorted(spec["tasks"])
    plan["tasks"] = list(tasks)
    reports = validated_reports(jobs, plan, tasks, 1)["orch"]
    review = ObservationReview(plan, tasks)
    scores = collect(jobs)
    assert scores["measurement_complete"] and scores["versions"] == [spec["model"]]
    rows = []
    paid = []
    for row in scores["attempts"]["orch"]:
        task = row["task"]
        attempt = reports[task, 1]
        inspected = review.inspect(jobs, [task, 1, "orch"], attempt, paid)
        assert row["automated"] == inspected["eligible_for_review"]
        d = jobs / "client-0" / task / "attempt-1"
        turns = [observation(d, i + 1) for i in range(len(attempt["turns"]))]
        rows.append(
            {
                **row,
                **inspected,
                "turns": turns,
                "patch_sha": sha(d / "changes.patch")
                if (d / "changes.patch").is_file()
                else None,
                "result": sha(d / "result.json"),
            }
        )
    assert [row["task"] for row in rows] == plan["tasks"]
    ledger = root / "ledger.jsonl"
    cost = ledger_check(read_lines(ledger), paid, spec["budget_usd"])
    assert (
        len(paid) <= spec["requests"]
        and abs(cost - sum(row["usage"]["usd"] for row in rows)) < 1e-10
    )
    return {
        "registration": REG,
        "execution_order": plan["tasks"],
        "plan": spec,
        "package": source,
        "audit": sha(Path(__file__)),
        "rows": rows,
        "requests": len(paid),
        "estimated_usd": cost,
        "rates": paid[0]["rates"],
        "ledger": sha(ledger),
        "exit": read(root / "exit.json")["runner_exit"],
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    root = Path(sys.argv[1]).resolve()
    # The single-client runner places the report beside the two controls.
    # Present both paths to the original multi-client validator without copying
    # or changing any result or journal.
    original = root / "jobs"
    assert (original / "report.json").is_file() and not (original / "client-0").exists()
    with TemporaryDirectory() as temp:
        view = Path(temp)
        (view / "client-0").symlink_to(original, target_is_directory=True)
        (view / "agent-config.yaml").symlink_to(original / "agent-config.yaml")
        for name in read(root / "plan.json")["tasks"]:
            (view / name).symlink_to(original / name, target_is_directory=True)
        if (original / "stopped.json").exists():
            (view / "stopped.json").symlink_to(original / "stopped.json")
        save(Path(sys.argv[3]), audit(root, Path(sys.argv[2]), view))
