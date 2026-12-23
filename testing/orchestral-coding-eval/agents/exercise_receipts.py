"""Reconcile a native B/D schedule from raw receipts, separate from judging."""

import argparse
import json
from pathlib import Path

import exercises
from exercise_stage import match_registration, reconcile
from exercises import HOLDOUT, holdout, limits, plan, practice, sha
from long_progress import report
from native import CLIENTS, native_steps
from score import (
    calls_in_order,
    check_turn,
    stop_receipt,
    tally,
    timing,
    turn_delivered,
    turn_paths,
)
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
        rows = calls_in_order(folder / "meter" / f"turn-{i}.jsonl")
        ok &= bool(
            len(rows) <= requests
            and turn_delivered(
                result["client"], turn, rows, folder / f"turn-{i}", seconds
            )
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


def collect(root, folder=None, registered=None):
    meta = read(root / "plan.json")
    campaign = meta.get("campaign", {})
    contract_spec = campaign.get("contract")
    recovery = campaign.get("continuation")
    if recovery:
        import observer_continuation

        if (
            not registered
            or sha(Path(observer_continuation.__file__)) != recovery["observer_guard"]
        ):
            raise ValueError("unregistered recovery")
    if registered or "registration" in campaign or contract_spec is not None:
        if not registered or not contract_spec or not campaign.get("registration"):
            raise ValueError("provide the original registered plan for a formal run")
        match_registration(meta, registered)
        exercises.verify_stage_files(meta, root)
    cases = dict(practice.TASKS)
    if meta["holdout"] is not None:
        if not folder or meta["holdout"] != HOLDOUT:
            raise ValueError("provide the sealed holdout directory")
        cases.update(holdout(folder))
    planned = schedule(meta, cases)
    if "campaign" in meta and len(planned) in (240, 300) and not registered:
        raise ValueError("missing registration for a complete B or D schedule")
    expected = {f"{task}-{rep}-{client}" for task, rep, client in planned}
    if {f.parent.name for f in root.glob("*/result.json")} - expected:
        raise ValueError("unscheduled attempts")
    rows, missing, clients = [], [], {}
    seen, versions, sessions, native_sessions = set(), set(), set(), set()
    contract = None
    billed = []
    by_position = []
    stop = None
    if (root / "stop.json").is_file():
        marker = read(root / "stop.json")
        if marker["planned"] != len(planned):
            raise ValueError("wrong stopped schedule")
        paths = [
            turn_paths(root / f"{name}-{rep}-{client}") for name, rep, client in planned
        ]
        stop = stop_receipt(
            paths,
            marker["completed"],
            root / "ledger.jsonl",
            meta["campaign"]["usd_cap"],
        )
    for position, (name, rep, client) in enumerate(planned):
        attempt = root / f"{name}-{rep}-{client}"
        meter = attempt / "meter"
        if stop and position >= stop["completed"]:
            missing.append(attempt.name)
            continue
        if (
            not (attempt / "result.json").is_file()
            or not (meter / "manifest.json").is_file()
        ):
            missing.append(attempt.name)
            continue
        result = read(attempt / "result.json")
        manifest = read(meter / "manifest.json")
        if recovery and str(position) in recovery["retained"]:
            if (
                manifest["sources"] != recovery["original_sources"]
                or observer_continuation.fingerprint(attempt)
                != recovery["retained"][str(position)]
            ):
                raise ValueError("changed original observation")
            # Only the observer differs. Preserve both digests in the registration
            # and check the original recording before comparing shared settings.
            manifest = {**manifest, "sources": contract_spec["sources"]}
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
        if "native_step_limits" in campaign or "native_step_limit" in manifest:
            requests = manifest["limits"][0]
            hints = {k: native_steps(k, requests) for k in CLIENTS}
            if (
                campaign.get("native_step_limits", {}).get(str(requests)) != hints
                or "native_step_limit" not in manifest
                or manifest["native_step_limit"] != hints[client]
            ):
                raise ValueError("client step limit differs from registration")
        shared = {k: manifest[k] for k in ["model", "reasoning", "context", "sources"]}
        if contract_spec and (
            any(
                shared[key] != contract_spec[key]
                for key in ("reasoning", "context", "sources")
            )
            or manifest["binary"] != campaign["clients"][client]
            or manifest["model"] != campaign["model"]
            or manifest.get("client_cargo_sha256") != campaign["client_cargo_sha256"]
        ):
            raise ValueError("attempt differs from registered stage contract")
        if "client_cargo_sha256" in manifest:
            shared["client_cargo_sha256"] = manifest["client_cargo_sha256"]
        contract = contract or shared
        if (
            shared != contract
            or clients.setdefault(client, manifest["binary"]) != manifest["binary"]
        ):
            raise ValueError("different model, client build or native launcher")
        turns = result["turns"]
        identity = read(meter / "turn-1.session")["session"]
        if not identity or identity in native_sessions:
            raise ValueError("missing or reused native session")
        native_sessions.add(identity)
        logs = []
        first_request = len(billed)
        for i, turn in enumerate(turns, 1):
            task = cases[name]
            readonly = task.get("family") in exercises.READ_ONLY or (
                i == 1 and task.get("mode") in {"long", "change"}
            )
            path = meter / f"turn-{i}.jsonl"
            log = calls_in_order(path)
            logs.append(log)
            changes = events(meter, i)
            if readonly and changes and not turn["violations"]:
                raise ValueError("unreported inspection mutation")
            if "campaign" in meta:
                billed.extend(
                    check_turn(
                        read(path.with_suffix(".cleanup")),
                        log,
                        changes,
                        meta["limits"][name],
                        contract["model"],
                    )
                )
            if (
                turn["violations"]
                or turn["timed_out"]
                or turn["output_limit"]
                or turn["exit_code"] != 0
            ) and len(turns) > i:
                raise ValueError("unexpected continuation after a failed turn")
        by_position.append(billed[first_request:])
        usage = tally(meter, len(turns), contract["model"], seen)
        versions.update(usage["versions"])
        if "campaign" in meta and usage != result.get("usage"):
            raise ValueError("recorded usage differs from meter evidence")
        rows.append(
            {
                "task": name,
                "repetition": rep,
                "client": client,
                "status": result["status"],
                "result_digest": sha(attempt / "result.json"),
                **timing(turns, meta["limits"][name][0]),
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
        if name in {"D17", "D18"}:
            rows[-1]["milestones"] = report(
                attempt, client, logs[0], rows[-1]["delivered_within_limits"]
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
                or contract.get("client_cargo_sha256")
                != campaign.get("client_cargo_sha256")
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
            if (root / "parallel.json").exists():
                from parallel_schedule import reconcile_order

                billed = reconcile_order(root, meta, by_position)
            actual = reconcile(root / "ledger.jsonl", billed, campaign["usd_cap"])
            if recovery:
                import hashlib

                prior = recovery["exposure"]
                end = 2 * (recovery["prior_requests"] - prior["requests"])
                prefix = b"".join(
                    (root / "ledger.jsonl").read_bytes().splitlines(keepends=True)[:end]
                )
                if (
                    hashlib.sha256(prefix).hexdigest() != recovery["admitted_ledger"]
                    or len(billed) + prior["requests"] > campaign["max_requests"]
                    or actual + prior["usd"] > campaign["usd_cap"]
                ):
                    raise ValueError("changed ledger prefix or exceeded overall cap")
            if abs(actual - sum(r["usage"]["usd"] for r in rows)) > 1e-8:
                raise ValueError("campaign total differs from ledger")
    return {
        "scope": "Metering and selected behavior only. Delivery does not establish task success.",
        "plan_digest": sha(root / "plan.json"),
        **({"continuation": recovery} if recovery else {}),
        **({"registration": campaign["registration"]} if registered else {}),
        "planned": len(planned),
        "recorded": len(rows),
        "missing": missing,
        **({"stop": stop} if stop else {}),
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
    parser.add_argument("--registered", type=Path)
    args = parser.parse_args()
    print(json.dumps(collect(args.campaign, args.holdout, args.registered), indent=2))
