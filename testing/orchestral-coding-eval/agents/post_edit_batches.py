"""Reconcile post-edit command batches in the closed foreground prefix and a release probe."""

import hashlib
import itertools
import re
import subprocess
import sys
from collections import Counter
from dataclasses import replace
from pathlib import Path

from a_campaign import CATALOG, STAGE_CATALOG, SUITE
from a_receipts import ObservationReview, read, validated_reports
from a_replacement import attempt_dir
from action_trace import executions, load
from exercises import HERE, save, sha
from meter import digest
from native import cargo_profile
from native_evidence import final_text, ledger_check
from response_rounds import matched
from score import calls_in_order, collect, read_lines, tally
from verification_rounds import audit

REPORTS = HERE.parent / "reports"
PREFIX = REPORTS / "2026-12-24-candidate-a-charges.json"
REG = "9469c409dcbff776e929ee23fe3b6d86978b9914131a9a0d7fd4aca402ca17de"


def targets(checks):
    return {
        name
        for check in checks
        if check["target"] != "test:coding_eval_contract"
        for name in check["fail_to_pass"]
    }


def command(action):
    if action.tool in {"exec_command", "bash"}:
        return action.args.get("cmd", action.args.get("command", ""))
    return ""


def tag(batch):
    words = [command(a) for a in batch]
    if any("cargo test" in s for s in words):
        return "test"
    if any("cargo fmt" in s for s in words):
        return "fmt"
    if words and all(s.startswith(("git status", "git diff")) for s in words):
        return "git_prefix"
    return "other"


def denials(batch):
    return sum(
        a.tool == "exec_command"
        and bool(a.error)
        and "workdir" in a.args
        and a.result.get("code")
        in {"exec_workdir_invalid", "exec_host_execution_denied"}
        for a in batch
    )


def evidence(cmd):
    output = cmd.stdout + "\n" + cmd.stderr
    return {
        "build_clock": re.findall(
            r"^ *Finished `test` profile [^\n]+ in (\S+[^\n]*)$", output, re.MULTILINE
        ),
        "reports": re.findall(
            r"^test result: (?:ok|FAILED)\. \d+ passed; [^\n]+$", output, re.MULTILINE
        ),
        "bind_denials": sum(
            "bind local HTTP fixture" in line and "PermissionDenied" in line
            for line in output.splitlines()
        ),
    }


def timeline(folder, arm, task, detail=False):
    turn = 1 + int(task["inspect_first"])
    path = folder / f"meter/turn-{turn}.jsonl"
    records = calls_in_order(path)
    actions = load(folder, arm, turn)
    checks = task["checks"]
    names = targets(checks)
    proof = audit(actions, records, names, {c["package"] for c in checks})
    batches = list(matched(records, actions))
    last = proof["last_edit"]
    target = proof["target_at"]
    counts = Counter()
    seen = {}
    steps = []
    for i, (phase, row, batch) in enumerate(batches, 1):
        steps.extend(replace(a, start=i, end=i) for a in batch)
        counts["requests"] += 1
        counts["directory_denials"] += denials(batch)
        if last is None or i <= last or not batch:
            continue
        counts["post"] += 1
        counts["post_poll"] += phase == "poll_only"
        counts["post_denials"] += denials(batch)
        counts["post_ms"] += row["ms"]
        for a in batch:
            text = command(a)
            if not text:
                continue
            if text in seen and seen[text][0] < i:
                counts["same_text"] += 1
                counts["same_text_after_denial"] += seen[text][1]
            seen[text] = (i, bool(denials([a])))
        if target is not None and i > target:
            counts["later"] += 1
            counts["later_" + tag(batch)] += 1
    assert counts["later"] == (proof["subsequent_tool_batches"] or 0)
    result = {
        "edit": last,
        "target": target,
        "hidden_only": not names,
        "counts": dict(counts),
    }
    if detail:
        answer = final_text(arm, (folder / f"turn-{turn}/stdout.txt").read_text())
        result.update(
            prompt=sha(folder / f"turn-{turn}/prompt.txt"),
            answer=digest(answer),
            journal=sha(path),
            tools=[r["calls"] for r in records],
            request_ms=[r["ms"] for r in records],
            gap_ms=[
                round(
                    (second["timing_ns"]["received"] - first["timing_ns"]["finished"])
                    / 1e6,
                    3,
                )
                for first, second in itertools.pairwise(records)
            ]
            if all("timing_ns" in r for r in records)
            else None,
            commands=[
                {
                    "start": c.start,
                    "end": c.end,
                    "cmd": digest(c.command),
                    "exit": c.exit_code,
                    "captured": c.complete_output,
                    "output": digest(c.stdout),
                    "stderr": digest(c.stderr),
                    **evidence(c),
                }
                for c in executions(steps)
            ],
        )
    return result


def history(root):
    previous = read(PREFIX)
    plan = read(root / "plan.json")
    assert sha(REPORTS / "2026-12-24-candidate-a.json") == previous["registration"]
    assert plan == read(REPORTS / "2026-12-24-candidate-a.json")
    assert plan["catalog"] == sha(CATALOG)
    tasks = {t["id"]: t for t in read(CATALOG)["tasks"]}
    names = previous["tasks"]
    assert len(names) == 9 and names == plan["tasks"][:9]
    arms = {}
    seen = set()
    for arm in plan["clients"]:
        stats = Counter()
        rows = []
        for name in names:
            for rep in range(1, 6):
                folder = attempt_dir(root, plan, (name, rep, arm))
                receipt = read(folder / "result.json")
                manifest = read(folder / "meter/manifest.json")
                assert [receipt["task"], receipt["repetition"]] == [name, rep]
                assert manifest["binary"] == plan["clients"][arm]
                assert not tasks[name]["inspect_first"] and len(receipt["turns"]) == 1
                usage = tally(folder / "meter", 1, plan["model"], seen)
                assert not usage["issues"] and usage["versions"] == [plan["model"]]
                row = timeline(
                    folder,
                    arm,
                    tasks[name],
                    detail=(
                        name == "instructions-empty-override"
                        and rep == 4
                        and arm == "orch"
                    ),
                )
                stats.update(row["counts"])
                stats.update(
                    attempts=1,
                    edits=int(row["edit"] is not None),
                    visible=int(not row["hidden_only"]),
                    target=int(row["target"] is not None),
                )
                if (
                    row["counts"].get("later")
                    or row["counts"].get("post_denials")
                    or not row["target"]
                ):
                    rows.append({"task": name, "rep": rep, **row})
        if arm in previous["arms"]:
            assert (
                stats["requests"] == previous["arms"][arm]["observations"]["requests"]
            )
        arms[arm] = {"counts": dict(stats), "later_or_unconfirmed": rows}
    return {"plan": previous["registration"], "prefix": sha(PREFIX), "arms": arms}


def release(root, *, registration=REG):
    # A caller adding a new rotation supplies its own frozen registration.
    # The default remains the exact plan for the original single-turn probe.
    spec = read(root / "plan.json")
    assert sha(root / "plan.json") == registration
    driver = sha(HERE / "override_trial.py")
    if registration == REG and driver != spec["driver"]:
        # Verify the original single-turn launcher from the pre-resume revision.
        raw = subprocess.check_output(
            [
                "git",
                "show",
                "a6464f425e7df4f0a86f58a7b208bc4c3be52dd1:testing/orchestral-coding-eval/agents/override_trial.py",
            ],
            cwd=HERE,
        )
        driver = hashlib.sha256(raw).hexdigest()
    assert driver == spec["driver"]
    assert spec["catalog"] == STAGE_CATALOG == sha(CATALOG) and spec["suite"] == SUITE
    assert all(sha(HERE / n) == h for n, h in spec["sources"].items())
    package = read(REPORTS / "2026-12-26-ignored-delivery.json")["package"]
    assert spec["revision"] == package["revision"]
    assert spec["configs"]["orch"]["client"]["sha256"] == package["executable_sha256"]
    for arm, c in spec["configs"].items():
        assert c["settings"] == sha(root / f"{arm}.settings.json")
        assert c["config"] == sha(root / f"{arm}.json")
    tools = read(root / "orch.settings.json")["tools"]
    plan = {
        **spec,
        "clients": {k: spec["configs"][k]["client"] for k in spec["order"]},
        "native_step_limits": {k: spec["configs"][k]["steps"] for k in spec["order"]},
        "native": spec["sources"],
        "wall_seconds": spec["wall"],
        "effort": spec["reasoning"],
        "client_cargo_sha256": hashlib.sha256(
            cargo_profile(tools.get("macos_sdk"))
        ).hexdigest(),
    }
    jobs = root / "jobs"
    tasks = {t["id"]: t for t in read(CATALOG)["tasks"] if t["id"] in plan["tasks"]}
    reports = validated_reports(jobs, plan, tasks, 1)
    review = ObservationReview(plan, tasks)
    scores = collect(jobs)
    assert scores["measurement_complete"] and scores["versions"] == [plan["model"]]
    rows = []
    paid = []
    for arm in spec["order"]:
        (row,) = scores["attempts"][arm]
        name = row["task"]
        attempt = reports[arm][name, 1]
        entry = [name, 1, arm]
        inspected = review.inspect(jobs, entry, attempt, paid)
        assert row["automated"] == inspected["eligible_for_review"]
        folder = attempt_dir(root, plan, entry)
        rows.append(
            {
                **row,
                **inspected,
                "timeline": timeline(folder, arm, tasks[name], True),
                "result": sha(folder / "result.json"),
                "patch": sha(folder / "changes.patch")
                if (folder / "changes.patch").is_file()
                else None,
            }
        )
    ledger = root / "ledger.jsonl"
    cost = ledger_check(read_lines(ledger), paid, spec["budget_usd"])
    assert (
        len(paid) <= spec["requests"]
        and abs(cost - sum(r["usage"]["usd"] for r in rows)) < 1e-10
    )
    return {
        "plan": spec,
        "registration": registration,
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
    old = history(Path(sys.argv[1]))
    new = release(Path(sys.argv[2]))
    original = next(
        r for r in old["arms"]["orch"]["later_or_unconfirmed"] if "prompt" in r
    )
    assert all(r["timeline"]["prompt"] == original["prompt"] for r in new["rows"])
    save(
        Path(sys.argv[3]),
        {
            "driver": sha(Path(__file__)),
            "scope": "Historical full nine-task prefix and one fresh release attempt per client. Post counts follow last explicit edit proposal. Later counts require observed direct named passes. Hidden checks stay in independent verification. Command strings classify proposals only. No score or causal savings.",
            "history": old,
            "release": new,
        },
    )
