"""Separate, once-only development supplement after the fixed four-worker disconnect."""

import argparse
import os
import subprocess
import sys
from pathlib import Path

from a_campaign import NATIVE, rotation
from a_receipts import read, stopped
from a_replacement import attempt_dir
from exercises import HERE, save, sha
from meter import check_upstream, quote
from reproduction_disconnect import exposure
from score import calls_in_order, read_lines

REGISTRATION = "c8beb8132fa26e999473fcefda8d71c6c87e2be68b8f3651ed5bbc5565147373"
LEDGER = "74ca12dfc2801b74965bd9e7a4dab112aa1257acc7bc1c25d53aa1716650001f"
REPORTS = HERE.parent / "reports"
OLD = REPORTS / "2026-12-24-verify-repair-plan.json"
WALL = 10800
CAP = 1.87


def split(plan, missing, broken):
    order = plan["order"]
    arms = list(plan["clients"])
    if order != rotation(plan["tasks"], arms) or not missing:
        raise ValueError("invalid rotation")
    counts, required = [], []
    for task in plan["tasks"]:
        block = [e for e in order if e[0] == task]
        seen = sum(e not in missing for e in block)
        counts.append(seen)
        required.extend(block[seen:])
    group = [e for e in order if e[:2] == broken[:2]]
    if (
        required != missing
        or not group
        or broken != group[0]
        or any(e not in required for e in group)
    ):
        raise ValueError("not a first-client interruption or not a contiguous suffix")
    return counts


def review(prior, ledger):
    plan = read(OLD)
    marker = prior / "jobs/stopped.json"
    if (
        sha(OLD) != REGISTRATION
        or sha(ledger) != LEDGER
        or read(prior / "plan.json") != plan
        or read(prior / "exit.json") != {"runner_exit": 1}
        or sha(marker)
        != "3ae774c9d0c4d2fb7a25746b3bba3aae32c152b4e3396c9cc23669796b731b5c"
    ):
        raise ValueError("not the registered incident")
    stop = stopped(prior / "jobs", plan, ledger)
    entries, requests, broken = [], {}, []
    for entry in plan["order"]:
        folder = attempt_dir(prior, plan, entry)
        file = folder / "result.json"
        if not file.is_file():
            if entry not in stop["missing"]:
                raise ValueError("missing recorded attempt")
            continue
        result = read(file)
        log = folder / "meter/turn-1.jsonl"
        rows = calls_in_order(log)
        if entry[:2] != [result["task"], result["repetition"]] or read_lines(
            log.with_suffix(".starts")
        ) != [{"id": r["id"], "index": r["index"]} for r in rows]:
            raise ValueError("unexpected attempt or starts")
        for r in rows:
            if r["id"] in requests or r.get("route") != plan["route"]:
                raise ValueError("changed route or duplicate")
            if r.get("provider_request_id"):
                if (
                    r["requested_model"] != plan["model"]
                    or quote(plan["model"], r["usage"]) != r["estimated_usd"]
                ):
                    raise ValueError("changed price")
            elif (
                r.get("rejected") == "RemoteDisconnected"
                and result["status"] == "infrastructure_error"
            ):
                broken.append(entry)
            else:
                raise ValueError("unverified incident")
            requests[r["id"]] = r
        entries.append({"entry": entry, "result": sha(file), "meter": sha(log)})
    (interrupted,) = broken
    counts = split(plan, stop["missing"], interrupted)
    events = read_lines(ledger)
    charges = exposure(
        events,
        [requests[e["id"]] for e in events if e["phase"] == "reserve"],
        plan["usd_cap"],
    )
    if (
        charges["requests_recorded"] != len(requests)
        or len(entries) != sum(counts) + 1
        or len(requests) + len(stop["missing"]) * plan["limits"][1]
        > plan["max_requests"]
        or CAP + charges["settled_estimated_usd"] + charges["reserved_unsettled_usd"]
        > plan["usd_cap"]
        or read(marker)["elapsed_ms"] + WALL * 1000 > plan["wall_seconds"] * 1000
    ):
        raise ValueError("exposure exceeds original resource bounds")
    return {
        "scope": "Closed incomplete rotation. No release or price credit.",
        "registration": REGISTRATION,
        "ledger": LEDGER,
        "marker": sha(marker),
        "completed_prefixes": counts,
        "interrupted": interrupted,
        **charges,
        "records": entries,
        "remaining": stop["missing"],
    }


def prepare(prior, meter, runner, native, out, live, *, cap=CAP):
    incident = review(prior, meter / "ledger.jsonl")
    plan = read(OLD)
    if (
        sha(native.parent / "tasks.json") != plan["catalog"]
        or {f: sha(native / f) for f in NATIVE} != plan["native"]
        or subprocess.check_output([runner, "suite-digest"], text=True).strip()
        != plan["suite"]
        or sha(Path(sys.executable)) != plan["python"]
    ):
        raise ValueError("changed clients, tools or suite")
    state = out / "meter"
    if not live:
        state.mkdir(parents=True, exist_ok=True)
    if (state / "ledger.jsonl").exists():
        raise ValueError("supplement ledger already used")
    settings = {}
    for key in ("baseline", "candidate"):
        arm = "baseline" if key == "baseline" else "orch"
        src = meter / (key + ".json")
        config = read(src)
        if sha(src) != plan["settings"][arm] or any(
            sha(Path(config["tools"][client])) != info["sha256"]
            for client, info in config["identities"].items()
        ):
            raise ValueError("changed original client")
        path = state / src.name
        expected = {**config, "cap": cap}
        if not path.exists() and not live:
            save(path, expected)
        if read(path) != expected:
            raise ValueError("changed supplemental settings")
        settings[key] = sha(path)
    supplement = {
        "scope": "Separate development supplement after the prior window closed. Do not pool time, assign a total price, or award release credit.",
        "original": REGISTRATION,
        "driver": sha(Path(__file__)),
        "runner": sha(runner),
        "completed_prefixes": incident["completed_prefixes"],
        "order": incident["remaining"],
        "settings": settings,
        "wall_seconds": WALL,
        "usd_cap": cap,
        "max_requests": len(incident["remaining"]) * plan["limits"][1],
        "decision": "Keep every recorded position. One replacement of the interrupted group in its original order. No further replacement of that group. Apply original correctness and verification gates for diagnostic review only.",
    }
    return incident, supplement


def run(args):
    prior, meter, runner, native, out = (
        args.prior,
        args.meter,
        args.runner,
        args.native,
        args.out,
    )
    incident, supplement = prepare(prior, meter, runner, native, out, args.live)
    if not args.live:
        save(args.incident, incident)
        save(args.plan, supplement)
        return
    if incident != read(args.incident) or supplement != read(args.plan):
        raise ValueError("registration mismatch")
    if any((p / ".git").exists() for p in [out, *out.parents]):
        raise ValueError("use a private output outside Git")
    plan = read(OLD)
    check_upstream(read(out / "meter/candidate.json").get("connect_port"))
    with (meter / "verify-repair-supplement.claim").open("x") as handle:
        print(sha(args.plan), file=handle)
    dispatch(prior, runner, native, out, plan, supplement)


def dispatch(prior, runner, native, out, plan, supplement):
    save(out / "plan.json", supplement)
    cmd = [
        runner,
        "run",
        "--repo",
        HERE.parents[2],
        "--output",
        out / "jobs",
        "--warm-dependencies",
        "--repetitions",
        "5",
        "--task-workers",
        str(plan["task_workers"]),
        "--timeout-secs",
        str(plan["limits"][0]),
        "--metered-stage-seconds",
        str(supplement["wall_seconds"]),
        "--completed-prefixes",
        ",".join(map(str, supplement["completed_prefixes"])),
    ]
    for task in plan["tasks"]:
        cmd.extend(["--task", task])
    for arm in plan["clients"]:
        path = out / (arm + ".json")
        settings = (
            out / "meter" / ("baseline.json" if arm == "baseline" else "candidate.json")
        )
        config = {
            "name": arm,
            "model": plan["model"],
            "requests_per_turn": plan["limits"][1],
            "argv": [
                sys.executable,
                "-B",
                str(native / "native.py"),
                "launch",
                str(settings),
                "orch" if arm == "baseline" else arm,
                "{config}",
                "{session_id}",
                "{prompt}",
            ],
        }
        previous = read(prior / path.name)
        previous["argv"][4] = str(settings)
        if previous != config:
            raise ValueError("changed native command")
        save(path, config)
        cmd.extend(["--agent-config", path])
    code = subprocess.run(cmd, check=False).returncode
    save(out / "exit.json", {"runner_exit": code})
    raise SystemExit(code)


if __name__ == "__main__":
    os.umask(0o077)
    ap = argparse.ArgumentParser(description=__doc__)
    for k in ("prior", "meter", "runner", "native", "out", "incident", "plan"):
        ap.add_argument(k, type=Path)
    ap.add_argument("--live", action="store_true")
    run(ap.parse_args())
