"""Reconcile a native B/D schedule from raw receipts, separate from judging."""

import argparse
import json
from pathlib import Path

import exercises
from exercise_stage import reconcile
from exercises import HOLDOUT, holdout, limits, plan, practice, sha
from score import read_lines, tally
from workspace_trace import events


def read(path):
    return json.loads(path.read_text())


def schedule(meta, cases):
    if meta["tasks"] != sha(practice.HERE / "tasks.json"):
        raise ValueError("changed practice suite")
    if meta["driver"] != sha(Path(exercises.__file__)):
        raise ValueError("use the exercise driver revision recorded by this campaign")
    names = list(meta["limits"])
    if not names or set(names) - cases.keys():
        raise ValueError("unknown or empty schedule")
    tasks = [cases[name] for name in names]
    if meta["limits"] != {task["id"]: list(limits(task)) for task in tasks}:
        raise ValueError("changed budgets")
    for count in (1, 5):
        expected = plan(tasks, count)
        if [list(key) for key in expected] == meta["order"]:
            return expected
    raise ValueError("unbalanced, reordered or incomplete schedule")


def delivered(folder, task, result):
    turns = result["turns"]
    if not 0 < len(turns) <= len(task["turns"]):
        raise ValueError("invalid number of recorded turns")
    seconds, requests, _ = limits(task)
    ok = result["status"] == "pending_review" and len(turns) == len(task["turns"])
    for i, turn in enumerate(turns, 1):
        prompt = (
            practice.prompt(task, i)
            if task["id"].startswith("D")
            else task["turns"][i - 1]
        )
        if (folder / f"turn-{i}" / "prompt.txt").read_text() != prompt:
            raise ValueError("changed user instruction")
        rows = read_lines(folder / "meter" / f"turn-{i}.jsonl")
        ok &= bool(
            rows
            and len(rows) <= requests
            and rows[-1].get("delivered")
            and not any(r.get("rejected") or r.get("disconnected") for r in rows)
            and 0 < turn["elapsed_ms"] <= seconds * 1000
            and turn["exit_code"] == 0
            and not turn["timed_out"]
            and not turn["output_limit"]
            and not turn["violations"]
        )
    return ok


def probe_result(folder, name):
    # Only report the separately checked property. This is never a score.
    path = folder / "behavior.json"
    if not path.is_file() or not name.startswith("D"):
        return None
    probe = read(path)
    if probe["probe"] != sha(practice.HERE / "check.py") or probe["delta"] != sha(
        folder / "turn-1" / "delta.json"
    ):
        raise ValueError("stale behavior evidence")
    return bool(probe["behavior"] and probe["exit"] == 0 and not probe["timeout"])


def collect(root, folder=None):
    meta = read(root / "plan.json")
    cases = dict(practice.TASKS)
    if meta["holdout"] is not None:
        if not folder or meta["holdout"] != HOLDOUT:
            raise ValueError("provide the sealed holdout directory")
        cases.update(holdout(folder))
    planned = schedule(meta, cases)
    expected = {f"{task}-{rep}-{client}" for task, rep, client in planned}
    if {f.parent.name for f in root.glob("*/result.json")} - expected:
        raise ValueError("unscheduled attempts")
    rows, missing, clients = [], [], {}
    seen, versions, sessions = set(), set(), set()
    contract = None
    billed = []
    for name, rep, client in planned:
        attempt = root / f"{name}-{rep}-{client}"
        meter = attempt / "meter"
        if (
            not (attempt / "result.json").is_file()
            or not (meter / "manifest.json").is_file()
        ):
            missing.append(attempt.name)
            continue
        result = read(attempt / "result.json")
        manifest = read(meter / "manifest.json")
        if (result["task"], result["client"], manifest["client"]) != (
            name,
            client,
            client,
        ):
            raise ValueError("attempt identity mismatch")
        if manifest["session"] in sessions or not manifest["session"]:
            raise ValueError("session reused between attempts")
        sessions.add(manifest["session"])
        if manifest["limits"] != meta["limits"][name][1:]:
            raise ValueError("different request or output ceiling")
        shared = {k: manifest[k] for k in ["model", "reasoning", "context", "sources"]}
        contract = contract or shared
        if (
            shared != contract
            or clients.setdefault(client, manifest["binary"]) != manifest["binary"]
        ):
            raise ValueError("different model, client build or native launcher")
        turns = result["turns"]
        for i, turn in enumerate(turns, 1):
            task = cases[name]
            readonly = task.get("family") in exercises.READ_ONLY or (
                i == 1 and task.get("mode") in {"long", "change"}
            )
            if readonly and events(meter, i) and not turn["violations"]:
                raise ValueError("unreported inspection mutation")
        usage = tally(meter, len(turns), contract["model"], seen)
        versions.update(usage["versions"])
        logs = [read_lines(meter / f"turn-{i}.jsonl") for i in range(1, len(turns) + 1)]
        for log in logs:
            billed.extend(
                r for r in sorted(log, key=lambda r: r["index"]) if "reserved_usd" in r
            )
        rows.append(
            {
                "task": name,
                "repetition": rep,
                "client": client,
                "status": result["status"],
                "exit": [turn["exit_code"] for turn in turns],
                "delivered_within_limits": delivered(attempt, cases[name], result)
                and not usage["issues"],
                "behavior_probe": probe_result(attempt, name),
                "provider_incomplete": sum(
                    r.get("status") == "incomplete" for log in logs for r in log
                ),
                "usage": usage,
            }
        )
    complete = (
        not missing
        and len(versions) == 1
        and not any(r["usage"]["issues"] for r in rows)
    )
    if complete and "campaign" in meta:
        campaign = meta["campaign"]
        if (root / "stop.json").exists():
            complete = False
        else:
            if (
                contract["model"] != campaign["model"]
                or clients != campaign["clients"]
                or len(billed) > campaign["max_requests"]
                or campaign["guard"]
                != sha(Path(__file__).with_name("exercise_stage.py"))
                or any(
                    sha(root / f"config-{n}.yaml") != value
                    for n, value in campaign["config"].items()
                )
            ):
                raise ValueError("campaign drift")
            actual = reconcile(root / "ledger.jsonl", billed, campaign["usd_cap"])
            if abs(actual - sum(r["usage"]["usd"] for r in rows)) > 1e-8:
                raise ValueError("campaign total differs from ledger")
    return {
        "scope": "Metering and selected behavior only. Delivery does not establish task success.",
        "plan_digest": sha(root / "plan.json"),
        "planned": len(planned),
        "recorded": len(rows),
        "missing": missing,
        "contract": contract,
        "clients": clients,
        "metering_complete": complete,
        "estimated_usd": round(sum(r["usage"]["usd"] for r in rows), 9)
        if complete
        else None,
        "attempts": rows,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("campaign", type=Path)
    parser.add_argument("--holdout", type=Path)
    args = parser.parse_args()
    print(json.dumps(collect(args.campaign, args.holdout), indent=2))
