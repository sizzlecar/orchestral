"""Exercise one complete client triplet without changing the frozen terminal matrix."""

import argparse
import json
import os
import time
from pathlib import Path

import terminal_probe
import terminal_review
import terminal_schedule as schedule
import terminal_trials as trials
from client_smoke import BINARIES
from terminal_schedule import MODEL, OUTPUT, sha256

PARENT = "9cfa261a7620850d571b6e4d7f6d6b1262062109af28ea4153d4d4637fcbb883"
QUALIFICATION = "006d38e921685323d6c59fac8fdfceb2d2dfcc684e17ffea628016ca1fd45463"
COST = 0.45
WALL = 4800


def read(path):
    return json.loads(path.read_text())


def selection(meta):
    inventory = meta["inventory"]
    if inventory["qualification_sha256"] != QUALIFICATION:
        raise ValueError("unrecognized qualification")
    slot = min(schedule.SLOTS, key=lambda s: trials.digest(f"{QUALIFICATION}:{s}"))
    positions = [
        i for i, (name, rep, _) in enumerate(meta["order"]) if name == slot and rep == 1
    ]
    if sorted(meta["order"][i][2] for i in positions) != sorted(BINARIES):
        raise ValueError("incomplete first triplet")
    return positions


def bind(previous, snapshot, program):
    if sha256(previous) != PARENT:
        raise ValueError("different qualified inventory")
    parent = read(previous)
    inventory = parent["inventory"]
    identity = snapshot["clients"]
    if not all(
        identity["orch"] == program and {**task["clients"], "orch": program} == identity
        for task in inventory["qualified"].values()
    ):
        raise ValueError("unexpected client")
    for task in inventory["qualified"].values():
        task["clients"] = identity
    inventory.update(client_tree=snapshot["client_tree"], sources=schedule.sources())
    meta = schedule.plan(inventory, COST, WALL)
    meta["verifier_transport"] = parent["verifier_transport"]
    meta["sample"] = {
        "scope": "Single public terminal task, first repetition, three clients, serial. No replacements, no other positions and no stage credit.",
        "parent": PARENT,
        "driver": sha256(Path(__file__)),
        "positions": selection(meta),
        "request_cap": 3 * schedule.REQUESTS,
    }
    return meta


def verify(root, key, previous, program, original):
    meta = trials.read_plan(root / "plan.json", key)
    expected = bind(previous, read(root / "client.json"), sha256(program))
    expected["nonce"] = meta["nonce"]
    if meta != expected:
        raise ValueError("modified sample")
    positions = selection(meta)
    slot = meta["order"][positions[0]][0]
    task = meta["inventory"]["qualified"][slot]
    if task["name"] != slot or task["policy"] != {"network_mode": "no-network"}:
        raise ValueError("expected original disconnected task")
    prompt = trials.Task((original / slot).resolve()).instruction
    if trials.digest(prompt) != task["instruction_sha256"]:
        raise ValueError("instruction drift")
    return meta, positions, {slot: prompt}


def preflight(root, meta):
    if terminal_probe.summarize(root / "offline")["live"]:
        raise ValueError("expected offline startup receipts")
    target = meta["inventory"]["qualified"][meta["order"][selection(meta)[0]][0]]
    for arm in BINARIES:
        row = read(root / "offline" / (arm + ".json"))
        if (
            not row["success"]
            or row["live"]
            or row["requests"] != 2
            or row["metadata"]["network_mode"] != "no-network"
            or row["metadata"]["binary_sha256"] != target["clients"][arm]
        ):
            raise ValueError("missing offline triplet")


def launch(args, meta, positions, prompts):
    root = args.root / "live"
    preflight(args.root, meta)
    secret = trials.provider_key()
    if not secret or root.exists():
        raise ValueError("not a fresh metered sample")
    from meter import check_upstream

    check_upstream(None)
    root.mkdir(mode=0o700)
    trials.write(root / "start.json", {"sha256": args.key, "time": time.time()})
    deadline = time.monotonic() + meta["wall_seconds"]
    spent = 0.0
    for count, index in enumerate(positions, 1):
        job, task, arm = trials.identify(meta, args.key, index)
        timeout = (
            sum(
                task[k]
                for k in ("agent_seconds", "verification_seconds", "build_seconds")
            )
            + 240
        )
        if (
            time.monotonic() + timeout > deadline
            or spent + trials.reservation(MODEL, OUTPUT) > COST
        ):
            raise RuntimeError("remaining time or funds insufficient")
        trial = root / job
        trial.mkdir()
        print("Starting", arm, index, flush=True)
        with trials.serving(
            trials.Meter(
                0,
                secret,
                MODEL,
                trial / "meter.jsonl",
                root / "ledger.jsonl",
                COST,
                meta["limits"],
                [prompts[meta["order"][index][0]]],
            )
        ) as meter:
            row = trials.remote_trial(
                args.host,
                args.remote,
                meter.server_port,
                job,
                "terminal_trials",
                [args.key, str(index)],
                timeout,
            )
        trials.write(trial / "result.json", row)
        if meter.exhausted:
            raise RuntimeError("meter exhausted")
        report = trials.reconcile_positions(
            root, meta, args.key, positions[:count], prompts=prompts
        )
        spent = report["estimated_usd"]
        trials.write(trial / "checked.json", report["trials"][-1])
        print(arm, report["requests"], spent, flush=True)
    trials.write(root / "summary.json", report)


def review(root, key, meta, positions, prompts):
    preflight(root, meta)
    output = root / "live"
    summary = trials.reconcile_positions(output, meta, key, positions, prompts=prompts)
    if (
        summary != read(output / "summary.json")
        or summary["requests"] > meta["sample"]["request_cap"]
    ):
        raise ValueError("inconsistent sample accounting")
    proof = read(root / "proof.json")
    pairs = terminal_review.bind_proofs(output, key, meta, positions, summary, proof)
    rows = []
    for position in positions:
        row, verdict = pairs[position]
        if verdict not in ("tests", "timeout"):
            raise ValueError("unresolved verifier, withhold the triplet")
        job, task, arm = trials.identify(meta, key, position)
        result = read(output / job / "result.json")
        rows.append(
            {
                "position": position,
                "client": arm,
                "version": result["version"],
                "binary": task["clients"][arm],
                "tests": result["tests"],
                "verifier": verdict,
                "answer_digest": result["visible_answer"],
                "proof": proof["trials"][str(position)],
                **{k: v for k, v in row.items() if k != "order"},
            }
        )
    return {
        "scope": "One qualified terminal task on Spark ARM64, one attempt per client. Automated delivery and original verifier only. Answer and constraint review pending. No stage credit.",
        "registration": key,
        "sample": meta["sample"],
        "harness": meta["inventory"]["sources"],
        "model": meta["model"],
        "effort": meta["effort"],
        "limits": meta["limits"],
        "seconds": task["agent_seconds"],
        "test_count": task["test_count"],
        "test_digest": task["test_digest"],
        "image": task["image"],
        "task_tree": task["tree"],
        "instruction_sha256": task["instruction_sha256"],
        "network": task["policy"],
        "cost_limit": meta["usd_cap"],
        "requests": summary["requests"],
        "estimated_usd": summary["estimated_usd"],
        "rows": rows,
        "ledger": sha256(output / "ledger.jsonl"),
        "proof": sha256(root / "proof.json"),
        "audit": sha256(Path(terminal_review.__file__)),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "previous", "program", "original"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--key")
    parser.add_argument("--host")
    parser.add_argument("--remote")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--live", action="store_true")
    mode.add_argument("--review", type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    if not args.key:
        if args.live or args.review:
            raise ValueError("missing registration")
        plan = bind(
            args.previous, read(args.root / "client.json"), sha256(args.program)
        )
        path = args.root / "plan.json"
        trials.write(path, plan)
        args.key = sha256(path)
    meta, positions, prompts = verify(
        args.root, args.key, args.previous, args.program, args.original
    )
    print(args.key, positions, flush=True)
    if args.live:
        if not args.host or not args.remote:
            raise ValueError("missing worker")
        launch(args, meta, positions, prompts)
    elif args.review:
        trials.write(args.review, review(args.root, args.key, meta, positions, prompts))


if __name__ == "__main__":
    main()
