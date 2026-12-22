"""Reconcile pinned native repair trials, without awarding content credit."""

import argparse
import json
from pathlib import Path

from a_campaign import HERE, REPEATS, SUITE, rotation, sha
from exercise_stage import reconcile
from native_evidence import final_text
from score import collect as mechanical
from score import read_lines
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


def turn_delivered(client, turn, rows, logs, limit):
    return bool(
        rows
        and rows[-1].get("delivered")
        and not any(c.get("rejected") or c.get("disconnected") for c in rows)
        and turn["exit_code"] == 0
        and not turn["timed_out"]
        and not turn["output_limit"]
        and 0 < turn["elapsed_ms"] <= limit * 1000
        and final_text(client, (logs / "stdout.txt").read_text())
    )


def wait_trace(records):
    """Count successful empty completion waits per exchange on the same process."""
    longest = waits = 0
    live = {}
    for record in records:
        payload = record["payload"]
        if payload["type"] != "tool_exchange_committed":
            continue
        outcomes = {x["call_id"]: x for x in payload["tool"]["content"]}
        following = {}
        for call in payload["assistant"]["content"]:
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
        "completed_wait_calls": waits,
        "longest_consecutive_one_second_or_less": longest,
    }


def collect(root, registered, ledger):
    plan = read(registered)
    jobs = root / "jobs"
    arms = list(plan["clients"])
    if (
        plan != read(root / "plan.json")
        or plan["suite"] != SUITE
        or plan["order"] != rotation(plan["tasks"], arms)
        or plan["catalog"] != sha(HERE.parent / "tasks.json")
        or plan["limits"] != [165, 12, 2048]
    ):
        raise ValueError("unexpected registered repair plan")
    tasks = {t["id"]: t for t in read(HERE.parent / "tasks.json")["tasks"]}
    score = mechanical(jobs)
    reports = {}
    for i, arm in enumerate(arms):
        report = read(jobs / f"client-{i}" / "report.json")
        execution = report["execution"]
        expected = {
            "client_order": arms,
            "tasks": plan["tasks"],
            "repetitions": REPEATS,
            "agent_timeout_secs_per_turn": 165,
            "metered_stage_seconds": plan["wall_seconds"],
            "warm_dependencies": True,
            "runner_binary_digest": plan["runner"],
            "orchestral_config_digest": sha(jobs / "agent-config.yaml"),
            "cargo_config_digest": plan["native"]["cargo-config.toml"],
        }
        if (
            report["suite_digest"] != plan["suite"]
            or report["base_commit"] != plan["base"]
            or report["agent"]["name"] != arm
            or report["agent"]["model"] != plan["model"]
            or any(execution[k] != v for k, v in expected.items())
        ):
            raise ValueError("execution differs from registration")
        for row in report["validations"]:
            name = row["task"]
            if (
                not row["valid"]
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
    seen = set()
    native_sessions = set()
    paid = []
    observations = []
    prompts = {}
    for task, rep, arm in plan["order"]:
        if (task, rep) not in reports[arm]:
            break
        attempt = reports[arm][task, rep]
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
            or manifest["binary"] != plan["clients"][arm]
            or manifest["sources"] != plan["native"]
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
            calls = sorted(read_lines(path), key=lambda c: c["index"])
            paid_turn = [r for r in calls if "reserved_usd" in r]
            cleanup = read(path.with_suffix(".cleanup"))
            changes = events(state, i)
            if (
                not cleanup["metering_complete"]
                or cleanup["campaign_exhausted"]
                or cleanup["workspace_mutated"] != bool(changes)
                or not 1 <= len(paid_turn) <= 12
                or any(r["usage"]["output_tokens"] > 2048 for r in paid_turn)
            ):
                raise ValueError("incomplete or out-of-budget turn")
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
        observations.append(
            {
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
        )
    if (
        len(observations) != sum(len(a) for a in reports.values())
        or len(paid) > plan["max_requests"]
    ):
        raise ValueError("schedule gap or request limit exceeded")
    if (
        not score["measurement_complete"]
        or len(observations) != len(plan["order"])
        or (jobs / "stopped.json").exists()
    ):
        raise ValueError("incomplete campaign")
    cost = reconcile(ledger, paid, plan["usd_cap"])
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
        "requests": len(paid),
        "estimated_usd": round(cost, 10),
        "observations": observations,
        "mechanical": score,
    }


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    for field in ["root", "registered", "ledger"]:
        ap.add_argument(field, type=Path)
    args = ap.parse_args()
    print(json.dumps(collect(args.root, args.registered, args.ledger), indent=2))
