"""Reconcile pinned native repair trials, without awarding content credit."""

import argparse
import json
from pathlib import Path

from a_campaign import (
    HERE,
    REPEATS,
    SELECTED_SCOPE,
    SELECTED_TASKS,
    STAGE_CATALOG,
    SUITE,
    SUITES,
    VERIFY_CATALOG,
    VERIFY_SCOPE,
    VERIFY_TASKS,
    rotation,
    sha,
)
from exercise_stage import reconcile
from meter import quote
from native import native_steps
from score import (
    calls_in_order,
    check_turn,
    read_lines,
    stop_receipt,
    turn_delivered,
    turn_paths,
)
from score import collect as mechanical
from workspace_trace import events


def read(path):
    return json.loads(path.read_text())


def validate_checks(task, result, directory, *, seeded=False):
    """Reconstruct named test outcomes from the verifier, never the client."""
    checks = task["checks"]
    if not checks or len(result["commands"]) != len(checks):
        raise ValueError("missing required checks")
    passed = True
    for i, (check, row) in enumerate(zip(checks, result["commands"], strict=True)):
        proc = row["process"]
        stdout = (directory / str(i) / "stdout.txt").read_text().splitlines()
        for group in ("fail_to_pass", "pass_to_pass"):
            if not check[group] or row[group] != check[group]:
                raise ValueError("changed test selection")
        expected = check["fail_to_pass"] + check["pass_to_pass"]
        missing = [name for name in expected if f"test {name} ... ok" not in stdout]
        failed = [
            s[5:-11]
            for s in stdout
            if s.startswith("test ") and s.endswith(" ... FAILED")
        ]
        if (
            sorted(row["failed_tests"]) != sorted(failed)
            or row["missing_tests"] != missing
        ):
            raise ValueError("verifier results differ from raw output")
        passed &= not proc["timed_out"] and not proc["output_limit"]
        if seeded:
            passed &= (
                proc["exit_code"] == 101
                and sorted(failed) == sorted(check["fail_to_pass"])
                and missing == check["fail_to_pass"]
            )
        else:
            passed &= proc["exit_code"] == 0 and not missing and not failed
    if result["passed"] != (passed and not seeded):
        raise ValueError("inconsistent verifier verdict")
    return passed


def wait_trace(records):
    """Count successful empty completion waits per exchange on the same process."""
    longest = waits = 0
    pure = launches = running = 0
    live = {}
    for record in records:
        payload = record["payload"]
        if payload["type"] != "tool_exchange_committed":
            continue
        outcomes = {x["call_id"]: x for x in payload["tool"]["content"]}
        following = {}
        calls = [
            v for v in payload["assistant"]["content"] if "call_id" in v and "name" in v
        ]
        pure += bool(calls) and all(
            c["name"] == "write_stdin" and not c["arguments"].get("chars")
            for c in calls
        )
        for call in calls:
            if call["name"] == "exec_command":
                launches += 1
                out = outcomes[call["call_id"]]
                running += not out["is_error"] and out["result"].get("alive") is True
                continue
            if call.get("name") != "write_stdin":
                continue
            args = call["arguments"]
            result = outcomes[call["call_id"]]
            if (
                result["is_error"]
                or args.get("wait_mode") != "completion"
                or args.get("chars")
            ):
                continue
            waits += 1
            delay = args.get("yield_time_ms")
            if type(delay) is not int or not 0 <= delay <= 1000:
                continue
            sid = args["session_id"]
            key = (record["run_id"], sid)
            span = live.get(key, 0) + 1
            longest = max(longest, span)
            response = result["result"]
            if response.get("alive") and response["session_id"] == sid:
                following[key] = span
        live = following
    return {
        "launches": launches,
        "running_after_launch": running,
        "wait_only_exchanges": pure,
        "completed_wait_calls": waits,
        "longest_consecutive_one_second_or_less": longest,
    }


def selected_rotation(plan):
    arms = ["baseline", "pi", "orch", "opencode"]
    turns = 4 * len(arms)
    return (
        plan.get("scope") == SELECTED_SCOPE
        and plan.get("catalog") == STAGE_CATALOG
        and plan.get("tasks") == list(SELECTED_TASKS)
        and list(plan.get("clients", {})) == arms
        and plan.get("order")
        == [entry for entry in rotation(SELECTED_TASKS, arms) if entry[1] == 1]
        and plan.get("turns") == turns
        and plan.get("max_requests") == turns * 12
        and plan.get("task_workers") == len(SELECTED_TASKS)
        and plan.get("wall_seconds") == 1800
        and plan.get("usd_cap") == 2
    )


def worker_assignment(plan):
    count = plan.get("task_workers", 1)
    if type(count) is not int or not 1 <= count <= 4:
        raise ValueError("invalid worker count")
    tasks = plan["tasks"]
    if count == 1:
        if "worker_tasks" in plan or "task_workers" in plan:
            raise ValueError("ambiguous serial schedule")
    elif (
        count > len(tasks)
        or (
            plan["scope"] != "stage A"
            and not selected_rotation(plan)
            and not (
                plan["scope"] == VERIFY_SCOPE
                and plan.get("catalog") == VERIFY_CATALOG
                and tasks == list(VERIFY_TASKS)
                and list(plan.get("clients", {}))
                == ["baseline", "pi", "orch", "opencode"]
            )
        )
        or plan["worker_tasks"] != [tasks[i::count] for i in range(count)]
    ):
        raise ValueError("changed worker assignment")
    return {name: idx % count for idx, name in enumerate(tasks)}


def reconcile_workers(ledger, streams, cap):
    """Only distinct workers may interleave. Reconcile global exposure in real time."""
    if len(streams) == 1:
        return reconcile(ledger, streams[0], cap)
    billed = {}
    for worker, rows in enumerate(streams):
        for row in rows:
            if row["id"] in billed:
                raise ValueError("duplicate charge across task streams")
            billed[row["id"]] = (worker, row)
    observed = [[] for _ in streams]
    issued = []
    for event in read_lines(ledger):
        if event["phase"] != "reserve":
            continue
        if event["id"] not in billed:
            raise ValueError("unattributed reservation")
        worker, row = billed[event["id"]]
        observed[worker].append(row)
        issued.append(row)
    if observed != streams:
        raise ValueError("missing or reordered request within a worker")
    return reconcile(ledger, issued, cap)


def stopped_workers(plan, folders, completed, ledger):
    # One failed worker can have issued requests while others were finishing.
    # Count each prefix separately. Never infer a price for missing settlements.
    assignment = worker_assignment(plan)
    streams = [[] for _ in range(plan["task_workers"])]
    closed = set()
    missing = []
    recorded = issued = denied = interrupted = 0
    traceable = True
    for entry, folder in zip(plan["order"], folders, strict=True):
        worker = assignment[entry[0]]
        result = folder / "result.json"
        paths = turn_paths(folder)
        if not result.is_file():
            if paths:
                raise ValueError("request outside a recorded attempt")
            closed.add(worker)
            missing.append(entry)
            continue
        if worker in closed:
            raise ValueError("attempt after worker stopped")
        recorded += 1
        broken = read(result)["status"] == "infrastructure_error"
        if broken:
            closed.add(worker)
            missing.append(entry)
        elif not paths:
            raise ValueError("missing completed turn records")
        for path in paths:
            starts = read_lines(path.with_suffix(".starts"))
            issued += len(starts)
            if broken:
                interrupted += len(starts)
            sent = []
            for row in calls_in_order(path):
                if row.get("rejected") == "campaign cap":
                    if not broken:
                        raise ValueError("completed after campaign cap")
                    denied += 1
                if "reserved_usd" in row:
                    sent.append({"index": row["index"], "id": row["id"]})
                    streams[worker].append(row)
            traceable &= sent == starts
    if recorded != completed or not missing:
        raise ValueError("inconsistent worker stop")
    spent = None
    try:
        if (
            traceable
            and issued
            and all(
                quote(r["requested_model"], r["usage"]) == r["estimated_usd"]
                for stream in streams
                for r in stream
            )
        ):
            spent = reconcile_workers(ledger, streams, plan["usd_cap"])
    except (OSError, KeyError, TypeError, ValueError):
        pass
    return {
        "stop": {
            "completed": len(folders) - len(missing),
            "planned": len(folders),
            "denied": denied,
            "request_starts": issued,
            "interrupted_request_starts": interrupted,
            "settled_usd_before_stop": spent,
        },
        "missing": missing,
        "metering_complete": False,
        "estimated_usd": None,
    }


def stopped(jobs, plan, ledger):
    # Rust saves the failing infrastructure row before stopping. Its turn
    # may have incurred charges, but it is not a completed observation.
    marker = read(jobs / "stopped.json")
    completed = marker["completed_attempts"]
    arms = list(plan["clients"])
    folders = [
        jobs / f"client-{arms.index(arm)}" / task / f"attempt-{rep}"
        for task, rep, arm in plan["order"]
    ]
    if not 0 <= completed <= len(folders):
        raise ValueError("invalid stopped count")
    if "task_workers" in plan:
        return stopped_workers(plan, folders, completed, ledger)
    for index, folder in enumerate(folders):
        result = folder / "result.json"
        if (index < completed) != result.is_file():
            raise ValueError("unexpected attempt after stop or missing record")
        if result.is_file() and read(result)["status"] == "infrastructure_error":
            if index != completed - 1:
                raise ValueError("continued after an infrastructure error")
            completed -= 1
    paths = [turn_paths(folder) for folder in folders]
    return {
        "stop": stop_receipt(paths, completed, ledger, plan["usd_cap"]),
        "missing": plan["order"][completed:],
        "metering_complete": False,
        "estimated_usd": None,
    }


def collect(root, registered, ledger):
    plan = read(registered)
    if plan.get("scope") == SELECTED_SCOPE:
        if not selected_rotation(plan):
            raise ValueError("invalid selected diagnostic rotation")
        return _collect(root, registered, ledger, 1)
    return _collect(root, registered, ledger, REPEATS)


def collect_triplet(root, registered, ledger):
    """One fresh, isolated rotation. Its logical repetition lives in the amendment."""
    plan = read(registered)
    if (
        plan.get("scope") != "A replacement"
        or len(plan["tasks"]) != 1
        or set(plan["clients"]) != {"pi", "orch", "opencode"}
        or len(plan["order"]) != 3
    ):
        raise ValueError("expected one complete A triplet")
    return _collect(root, registered, ledger, 1)


def validated_reports(jobs, plan, tasks, repetitions):
    """Verify runner metadata and both controls before reading candidate results."""
    arms = list(plan["clients"])
    workers = plan.get("task_workers", 1)
    aligned = "native_step_limits" in plan
    limit = plan["limits"][1]
    reports = {}
    scheduled = set(plan["tasks"])
    interrupted = (jobs / "stopped.json").is_file()
    inventory = None
    for i, arm in enumerate(arms):
        report = read(jobs / f"client-{i}" / "report.json")
        execution = report["execution"]
        expected = {
            "client_order": arms,
            "tasks": plan["tasks"],
            "repetitions": repetitions,
            "agent_timeout_secs_per_turn": 165,
            "metered_stage_seconds": plan["wall_seconds"],
            "warm_dependencies": True,
            "runner_binary_digest": plan["runner"],
            "orchestral_config_digest": sha(jobs / "agent-config.yaml"),
            "cargo_config_digest": plan["native"]["cargo-config.toml"],
        }
        if plan.get("completed_prefixes") is not None:
            expected["completed_prefixes"] = plan["completed_prefixes"]
            if report["mode"] != "supplement":
                raise ValueError("not a supplement")
        elif "completed_prefixes" in execution or report.get("mode") == "supplement":
            raise ValueError("unregistered supplement")
        if (
            type(execution.get("task_workers", 1)) is not int
            or execution.get("task_workers", 1) != workers
            or ("requests_per_turn" in execution) != aligned
            or (aligned and execution["requests_per_turn"] != limit)
            or report["suite_digest"] != plan["suite"]
            or report["base_commit"] != plan["base"]
            or report["agent"]["name"] != arm
            or report["agent"]["model"] != plan["model"]
            or any(execution[k] != v for k, v in expected.items())
        ):
            raise ValueError("execution differs from registration")
        # The runner records both controls for all clients before starting
        # any attempt. A stopped campaign may not have reached every task.
        controls = {r["task"] for r in report["validations"]}
        if (
            len(controls) != len(report["validations"])
            or not controls <= scheduled
            or (not interrupted and controls != scheduled)
            or (inventory is not None and controls != inventory)
            or any(r["task"] not in controls for r in report["attempts"])
        ):
            raise ValueError("missing, repeated or unexpected task controls")
        inventory = controls
        for row in report["validations"]:
            name = row["task"]
            if (
                row["valid"] is not True
                or not validate_checks(
                    tasks[name], row["reference"], jobs / name / "reference"
                )
                or not validate_checks(
                    tasks[name],
                    row["regression"],
                    jobs / name / "regression",
                    seeded=True,
                )
            ):
                raise ValueError("reference or negative control failed")
        reports[arm] = {(r["task"], r["repetition"]): r for r in report["attempts"]}
        if len(reports[arm]) != len(report["attempts"]):
            raise ValueError("duplicate attempt")
    return reports


class ObservationReview:
    """Keep prompt and session identity checks across independent output directories."""

    def __init__(self, plan, tasks):
        self.plan = plan
        self.tasks = tasks
        self.seen = set()
        self.native_sessions = set()
        self.prompts = {}

    def inspect(self, jobs, entry, attempt, paid):
        task, rep, arm = entry
        plan, tasks = self.plan, self.tasks
        arms = list(plan["clients"])
        aligned = "native_step_limits" in plan
        hints = plan.get("native_step_limits", {})
        seen, native_sessions, prompts = self.seen, self.native_sessions, self.prompts
        folder = jobs / f"client-{arms.index(arm)}" / task / f"attempt-{rep}"
        if (
            attempt != read(folder / "result.json")
            or attempt["status"] == "infrastructure_error"
        ):
            raise ValueError("invalid attempt receipt")
        state = folder / "meter"
        client = "orch" if arm == "baseline" else arm
        manifest = read(state / "manifest.json")
        if (
            manifest["client"] != client
            or manifest.get("route") != plan.get("route")
            or ("native_step_limit" in manifest) != aligned
            or (aligned and manifest["native_step_limit"] != hints[arm])
            or manifest["binary"] != plan["clients"][arm]
            or manifest["sources"] != plan["native"]
            or manifest.get("client_cargo_sha256") != plan.get("client_cargo_sha256")
            or manifest["reasoning"] != plan["effort"]
            or manifest["model"] != plan["model"]
            or manifest["limits"] != plan["limits"][1:]
            or not manifest["session"]
            or manifest["session"] in seen
        ):
            raise ValueError("mismatched client session")
        seen.add(manifest["session"])
        expected = 1 + int(tasks[task].get("inspect_first", False))
        turns = attempt["turns"]
        hit_cap = False
        complete = len(turns) == expected
        if not 1 <= len(turns) <= expected:
            raise ValueError("invalid turn count")
        for i, turn in enumerate(turns, 1):
            log = folder / f"turn-{i}"
            prompt = sha(log / "prompt.txt")
            if prompt != prompts.setdefault((task, i), prompt):
                raise ValueError("different user instructions")
            if i == 1:
                identity = read(state / "turn-1.session")["session"]
                if not identity or identity in native_sessions:
                    raise ValueError("reused native session")
                native_sessions.add(identity)
            path = state / f"turn-{i}.jsonl"
            calls = calls_in_order(path)
            if any(row.get("route") != plan.get("route") for row in calls):
                raise ValueError("changed provider route")
            cleanup = read(path.with_suffix(".cleanup"))
            changes = events(state, i)
            paid_turn = check_turn(
                cleanup, calls, changes, plan["limits"], plan["model"]
            )
            if (
                expected == 2
                and i == 1
                and changes
                and (not attempt["violations"] or len(turns) > 1)
            ):
                raise ValueError("continued after inspection write")
            hit_cap |= any(r.get("rejected") == "request cap" for r in calls)
            paid.extend(paid_turn)
            complete &= turn_delivered(client, turn, calls, log, 165)
        patch = attempt["verification"]
        verified = bool(
            patch and validate_checks(tasks[task], patch, folder / "verification")
        )
        waits = None
        if client == "orch":
            logs = list((folder / "session-journals").rglob("session-*.json"))
            if len(logs) == 1:
                waits = wait_trace(read(logs[0]))
        return {
            "task": task,
            "repetition": rep,
            "arm": arm,
            "delivered": complete,
            "request_cap_denial": hit_cap,
            "orch_waits": waits,
            "verified": verified,
            "eligible_for_review": bool(
                complete
                and verified
                and not attempt["violations"]
                and attempt["status"] == "passed"
            ),
        }


def _collect(root, registered, ledger, repetitions, *, catalog=None):
    # Only an explicitly pinned development catalog may replace the embedded
    # suite, for joining separately registered rotations in one analysis.
    if catalog is None:
        catalog, suite = HERE.parent / "tasks.json", SUITE
    else:
        suite = SUITES.get(sha(catalog))
        if not suite:
            raise ValueError("unknown development catalog")
    plan = read(registered)
    jobs = root / "jobs"
    arms = list(plan["clients"])
    limit = plan["limits"][1]
    # Frozen v1 rotations recorded only the outer meter. They cannot be mixed
    # with observations from runners that also set native step limits.
    aligned = "native_step_limits" in plan
    hints = {k: native_steps("orch" if k == "baseline" else k, limit) for k in arms}
    if (
        plan != read(root / "plan.json")
        or (aligned and plan["native_step_limits"] != hints)
        or plan["suite"] != suite
        or plan["order"]
        != [row for row in rotation(plan["tasks"], arms) if row[1] <= repetitions]
        or plan["catalog"] != sha(catalog)
        or plan["limits"] != [165, 12, 2048]
    ):
        raise ValueError("unexpected registered repair plan")
    assignment = worker_assignment(plan)
    workers = plan.get("task_workers", 1)
    tasks = {t["id"]: t for t in read(catalog)["tasks"]}
    score = mechanical(jobs, catalog=catalog)
    reports = validated_reports(jobs, plan, tasks, repetitions)
    review = ObservationReview(plan, tasks)
    paid = [[] for _ in range(workers)]
    observations = []
    for entry in plan["order"]:
        task, rep, arm = entry
        if (task, rep) not in reports[arm]:
            break
        observations.append(
            review.inspect(jobs, entry, reports[arm][task, rep], paid[assignment[task]])
        )
    if (
        len(observations) != sum(len(a) for a in reports.values())
        or sum(map(len, paid)) > plan["max_requests"]
    ):
        raise ValueError("schedule gap or request limit exceeded")
    if (
        not score["measurement_complete"]
        or len(observations) != len(plan["order"])
        or (jobs / "stopped.json").exists()
    ):
        raise ValueError("incomplete campaign")
    cost = reconcile_workers(ledger, paid, plan["usd_cap"])
    if (
        abs(
            cost
            - sum(
                row["usage"]["usd"] for arm in score["attempts"].values() for row in arm
            )
        )
        > 1e-8
    ):
        raise ValueError("cost mismatch")
    return {
        "scope": "Mechanical checks only. Review verification claims and user constraints independently.",
        "registration": sha(registered),
        "recorded": len(observations),
        "requests": sum(map(len, paid)),
        "estimated_usd": round(cost, 10),
        "observations": observations,
        "mechanical": score,
    }


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    for field in ["root", "registered", "ledger"]:
        ap.add_argument(field, type=Path)
    args = ap.parse_args()
    if (args.root / "jobs/stopped.json").exists():
        plan = read(args.registered)
        if plan != read(args.root / "plan.json"):
            ap.error("unexpected registered repair plan")
        print(json.dumps(stopped(args.root / "jobs", plan, args.ledger), indent=2))
        raise SystemExit(1)
    print(json.dumps(collect(args.root, args.registered, args.ledger), indent=2))
