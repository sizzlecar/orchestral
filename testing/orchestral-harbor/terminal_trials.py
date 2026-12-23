"""Freeze and run serial, metered native terminal trials on an isolated worker."""

import argparse
import hashlib
import json
import os
import re
import sys
import time
from collections import Counter
from pathlib import Path

from harbor.models.task.task import Task

from phase_network import archive_options
from phase_report import validate_lock
from terminal_schedule import (
    HERE,
    MODEL,
    OUTPUT,
    REQUESTS,
    fingerprint,
    inventory,
    plan,
    sha256,
    validate,
)
from terminal_transport import remote_trial, run_harbor
from verifier_evidence import verifier_evidence

sys.path.insert(0, str(HERE / "src"))
sys.path.insert(0, str(HERE.parent / "orchestral-coding-eval" / "agents"))

from meter import PRICES, Meter, digest, quote, reservation
from native import provider_key
from native_evidence import final_text, ledger_check
from score import add_tokens, read_lines, stop_receipt, usage_summary

from terminal_probe import serving


def write(path, value):
    with path.open("x") as out:
        print(json.dumps(value, indent=2, allow_nan=False), file=out)


def identify(meta, key, index):
    if not re.fullmatch("[0-9a-f]{64}", key) or not 0 <= index < len(meta["order"]):
        raise ValueError("invalid trial reference")
    slot, _, arm = meta["order"][index]
    job = "trial-" + digest(f"{key}-{index}")[:18]
    return job, meta["inventory"]["qualified"][slot], arm


def read_plan(path, key):
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != key:
        raise ValueError("changed plan")
    meta = json.loads(raw)
    validate(meta)
    return meta


def check_agent(data, contract, kwargs):
    config = data["config"]
    agent = config["agent"]
    info = data["agent_info"]
    arm = kwargs["arm"]
    if (
        data["task_name"] != contract["name"]
        or config["user_agent"]
        or config["source_trial"]
        or agent["name"] != "metered_agent:Metered"
        or agent["kwargs"] != kwargs
        or agent["model_name"] != "openai/" + MODEL
        or any(
            v is not None and v is not False and v != []
            for k, v in agent.items()
            if k not in {"name", "kwargs", "model_name"}
        )
        or info["name"] != "metered-native"
        or not info["version"]
        or info["model_info"] != {"provider": "openai", "name": MODEL}
    ):
        raise ValueError("unexpected native trial")
    observed = (data.get("agent_result") or {}).get("metadata")
    if not observed:
        if data.get("exception_info"):
            return None
        raise ValueError("missing CLI measurements")
    expected = {
        "client": arm,
        "binary_sha256": contract["clients"][arm],
        "image": contract["image"],
        "instruction_sha256": contract["instruction_sha256"],
        "network_mode": contract["policy"]["network_mode"],
        "package_hosts": contract["policy"].get("allowed_hosts", []),
        "usage_scope": "external meter only",
    }
    if (
        any(observed[k] != v for k, v in expected.items())
        or type(observed["elapsed_ms"]) is not int
        or observed["elapsed_ms"] <= 0
        or type(observed["handoff_processes"]) is not int
        or observed["handoff_processes"] < 0
        or (
            observed["handoff_processes"]
            and (not contract["service"] or observed["exit_code"] != 0)
        )
        or (type(observed["exit_code"]) is not int and not data.get("exception_info"))
    ):
        raise ValueError("unverified client, task, timing or isolation")
    return observed


def check_verifier(data, path, contract):
    reward = (data.get("verifier_result") or {}).get("rewards")
    if reward != {"reward": 1.0}:
        return None
    evidence = verifier_evidence(path.parent)
    if (evidence["tests"], evidence["identities"]) != (
        contract["test_count"],
        contract["test_digest"],
    ):
        raise ValueError("verifier changed or tests missing")
    return evidence


def worker(job, endpoint, key, index):
    from metered_agent import execution_contract

    if not re.fullmatch("[0-9a-f]{64}", key):
        raise ValueError("invalid plan reference")
    root = Path.cwd()
    meta = read_plan(root / f"plan-{key}.json", key)
    expected, task, arm = identify(meta, key, index)
    if job != expected or endpoint != str(root / (expected + ".sock")):
        raise ValueError("unplanned trial")
    clients = root / "peers"
    if fingerprint(clients) != meta["inventory"]["client_tree"]:
        raise ValueError("client distribution changed")
    output = root / job
    output.mkdir(mode=0o700)
    frozen = output / "contract.json"
    write(frozen, task)
    execution_contract(frozen)
    target = Path(task["task_dir"])
    verifier, cache = archive_options(Path(task["cache"]) if task["cache"] else None)
    if "verifier_transport" in meta and meta["verifier_transport"] != cache:
        raise ValueError(
            "different verifier transport from the replacement registration"
        )
    load = os.getloadavg()
    rc, path, data = run_harbor(
        target,
        output,
        clients,
        arm,
        endpoint,
        MODEL,
        contract=frozen,
        verifier_args=verifier,
    )
    validate_lock(path, target, task["lock_digest"], cache, clients=clients)
    kwargs = {
        "clients": str(clients),
        "endpoint": endpoint,
        "arm": arm,
        "contract": str(frozen),
    }
    observed = check_agent(data, task, kwargs)
    evidence = check_verifier(data, path, task)
    stdout = path.parent / "agent/stdout.txt"
    visible = ""
    if stdout.exists() and observed and observed["exit_code"] == 0:
        visible = final_text(arm, stdout.read_text())
    return {
        "job": job,
        "index": index,
        "plan": key,
        "order": meta["order"][index],
        "receipt": sha256(path),
        "lock": sha256(path.with_name("lock.json")),
        "version": data["agent_info"]["version"],
        "harbor_exit": rc,
        "exception": (data.get("exception_info") or {}).get("exception_type"),
        "metadata": observed,
        "reward": (data.get("verifier_result") or {}).get("rewards"),
        "tests": evidence,
        "stdout": sha256(stdout) if stdout.exists() else None,
        "visible_answer": digest(visible) if visible else None,
        "load_before": load,
        "load_after": os.getloadavg(),
    }


def delivered(metadata, harbor_exit, exception, visible, calls, seconds):
    return bool(
        metadata.get("exit_code") == 0
        and harbor_exit == 0
        and not exception
        and visible
        and calls
        and calls[-1].get("delivered") is True
        and 0 < metadata["elapsed_ms"] <= seconds * 1000
        and not any(c.get("rejected") or c.get("disconnected") for c in calls)
    )


def reconcile(folder, meta, key, count):
    return reconcile_positions(folder, meta, key, range(count))


def matches_prompt(arm, task, issued, prompt):
    if any(r["current_prompt"] for r in issued):
        return True
    # The frozen relay matched literal substrings. OpenCode renders an argv
    # containing quotes as one escaped, quoted user message. Reproduce that
    # representation from the locked original, never unescape recorded text.
    if arm != "opencode" or not prompt or digest(prompt) != task["instruction_sha256"]:
        return False
    quoted = '"' + prompt.replace('"', '\\"') + '"'
    return issued[0].get("user_digests") == [digest(quoted)]


def reconcile_positions(folder, meta, key, positions, *, prompts=None):
    """Check an ordered selection without renumbering jobs or changing identities."""
    if not positions or list(positions) != sorted(set(positions)):
        raise ValueError("empty, duplicate or reordered trial selection")
    seen, versions, requests, summaries = set(), {}, [], []
    for index in positions:
        job, task, arm = identify(meta, key, index)
        trial = folder / job
        row = json.loads((trial / "result.json").read_text())
        calls = sorted(read_lines(trial / "meter.jsonl"), key=lambda r: r["index"])
        starts = read_lines(trial / "meter.starts")
        issued = [c for c in calls if "reserved_usd" in c]
        if (
            row["job"] != job
            or row["plan"] != key
            or row["index"] != index
            or row["order"] != meta["order"][index]
            or versions.setdefault(arm, row["version"]) != row["version"]
            or row["receipt"] in seen
            or not row["receipt"]
            or [r["index"] for r in calls] != list(range(1, len(calls) + 1))
            or not 0 < len(issued) <= REQUESTS
            or [(s["id"], s["index"]) for s in starts]
            != [(r["id"], r["index"]) for r in issued]
            or not matches_prompt(
                arm, task, issued, (prompts or {}).get(meta["order"][index][0])
            )
            or any(c.get("rejected") == "campaign cap" for c in calls)
        ):
            raise ValueError(f"unmatched trial or meter evidence in {job}")
        seen.add(row["receipt"])
        for request in issued:
            ids = {
                (k, request.get(k))
                for k in ("response_id", "id", "provider_request_id")
            }
            amount = quote(MODEL, request["usage"])
            if (
                any(not identity for _, identity in ids)
                or seen.intersection(ids)
                or request["model"] != MODEL
                or request["requested_model"] != MODEL
                or request["rates"] != list(PRICES[MODEL])
                or request["usage"]["output_tokens"] > OUTPUT
                or amount is None
                or amount != request["estimated_usd"]
            ):
                raise ValueError(f"unverified provider or cost in {job}")
            seen.update(ids)
        requests.extend(issued)
        result = row["metadata"] or {}
        if result and (
            result.get("client") != arm
            or result.get("binary_sha256") != task["clients"][arm]
            or result.get("image") != task["image"]
            or result.get("instruction_sha256") != task["instruction_sha256"]
        ):
            raise ValueError("unexpected client or task identity")
        tests = row["tests"]
        if (row["reward"] == {"reward": 1.0}) != bool(tests) or (
            tests
            and (tests["tests"], tests["identities"])
            != (task["test_count"], task["test_digest"])
        ):
            raise ValueError("inconsistent independent verification")
        delivery = delivered(
            result,
            row["harbor_exit"],
            row["exception"],
            row["visible_answer"],
            calls,
            task["agent_seconds"],
        )
        totals = Counter(
            requests=len(issued), denied=sum("rejected" in c for c in calls)
        )
        for call in issued:
            add_tokens(totals, call, 1)
        cost = sum(c["estimated_usd"] for c in issued)
        summaries.append(
            {
                "order": row["order"],
                "receipt": row["receipt"],
                "delivery": delivery,
                "verification": bool(row["tests"]),
                "elapsed_ms": result.get("elapsed_ms"),
                "exit_code": result.get("exit_code"),
                "exception": row["exception"],
                "handoff_processes": result.get("handoff_processes"),
                "requests": len(issued),
                "estimated_usd": cost,
                "usage": usage_summary({MODEL}, set(), totals, cost),
                "review": "pending",
            }
        )
    spent = ledger_check(read_lines(folder / "ledger.jsonl"), requests, meta["usd_cap"])
    return {
        "plan": key,
        "trials": summaries,
        "requests": len(requests),
        "estimated_usd": spent,
    }


def stop_campaign(root, meta, key, completed, reason):
    paths = [
        [root / identify(meta, key, i)[0] / "meter.jsonl"]
        for i in range(len(meta["order"]))
    ]
    write(
        root / "stop.json",
        {
            "reason": reason,
            "stop": stop_receipt(
                paths, completed, root / "ledger.jsonl", meta["usd_cap"]
            ),
            "missing": meta["order"][completed:],
            "metering_complete": False,
            "estimated_usd": None,
        },
    )
    raise SystemExit("campaign stopped: " + reason)


def run(args):
    key = args.sha256
    meta = read_plan(args.plan, key)
    prompts = {}
    for slot, task in meta["inventory"]["qualified"].items():
        folder = args.tasks if task["name"] == slot else args.reserves
        instruction = Task((folder / task["name"]).resolve()).instruction
        if digest(instruction) != task["instruction_sha256"]:
            raise ValueError("wrong instruction")
        prompts[slot] = instruction
    if not args.live:
        print("Plan and prompts checked. No live calls.")
        return
    secret = provider_key()
    root = args.output.resolve()
    root.mkdir(mode=0o700)
    write(root / "plan.json", meta)
    stop = time.monotonic() + meta["wall_seconds"]
    write(root / "start.json", {"sha256": key, "time": time.time()})
    spent = 0.0
    for index, (slot, _, _) in enumerate(meta["order"]):
        job, task, _ = identify(meta, key, index)
        timeout = (
            sum(
                task[k]
                for k in ("agent_seconds", "verification_seconds", "build_seconds")
            )
            + 240
        )
        if time.monotonic() + timeout > stop:
            stop_campaign(
                root,
                meta,
                key,
                index,
                "insufficient remaining time for original task budgets",
            )
        if spent + reservation(MODEL, OUTPUT) > meta["usd_cap"]:
            stop_campaign(
                root, meta, key, index, "insufficient budget for first request"
            )
        trial = root / job
        trial.mkdir()
        with serving(
            Meter(
                0,
                secret,
                MODEL,
                trial / "meter.jsonl",
                root / "ledger.jsonl",
                meta["usd_cap"],
                meta["limits"],
                [prompts[slot]],
            )
        ) as meter:
            result = remote_trial(
                args.host,
                args.remote,
                meter.server_port,
                job,
                "terminal_trials",
                [key, str(index)],
                timeout,
            )
        write(trial / "result.json", result)
        if meter.exhausted:
            stop_campaign(root, meta, key, index, "campaign budget exhausted")
        summary = reconcile(root, meta, key, index + 1)
        spent = summary["estimated_usd"]
        write(trial / "checked.json", summary["trials"][-1])
        print(index + 1, job, summary["requests"], summary["estimated_usd"], flush=True)
    write(root / "summary.json", summary)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    subs = parser.add_subparsers(dest="command", required=True)
    inv = subs.add_parser("inventory")
    inv.add_argument("report", type=Path)
    inv.add_argument("folders", type=Path, nargs="+")
    inv.add_argument("--cache", type=Path)
    prepare = subs.add_parser("plan")
    prepare.add_argument("inventory", type=Path)
    prepare.add_argument("output", type=Path)
    prepare.add_argument("--usd", required=True, type=float)
    prepare.add_argument("--seconds", required=True, type=int)
    live = subs.add_parser("run")
    for field in ("host", "remote", "sha256"):
        live.add_argument(field)
    for field in ("plan", "tasks", "reserves", "output"):
        live.add_argument(field, type=Path)
    live.add_argument("--live", action="store_true")
    job = subs.add_parser("worker")
    for field in ("job", "endpoint", "key"):
        job.add_argument(field)
    job.add_argument("index", type=int)
    args = parser.parse_args()
    os.umask(0o077)
    if args.command == "inventory":
        print(json.dumps(inventory(args.report, args.folders, args.cache), indent=2))
    elif args.command == "plan":
        write(
            args.output,
            plan(json.loads(args.inventory.read_text()), args.usd, args.seconds),
        )
        print(sha256(args.output))
    elif args.command == "worker":
        print(json.dumps(worker(args.job, args.endpoint, args.key, args.index)))
    else:
        run(args)


if __name__ == "__main__":
    main()
