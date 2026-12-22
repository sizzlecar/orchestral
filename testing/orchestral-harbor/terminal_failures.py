"""Run offline negative controls through the real three native Harbor clients."""

import argparse
import json
import os
import sys
import uuid
from pathlib import Path

sys.path.insert(
    0, str(Path(__file__).resolve().parents[1] / "orchestral-coding-eval" / "agents")
)

from meter import digest
from native_evidence import ledger_check
from score import calls_in_order, read_lines

from terminal_probe import (
    CLIENTS,
    MODEL,
    PROMPT,
    TIMEOUT_SECONDS,
    Meter,
    remote_trial,
    serving,
    simulated,
)
from terminal_trials import delivered

FAULTS = ("timeout", "request-cap")


def run(host, remote, output):
    output.mkdir()
    for fault in FAULTS:
        for arm in CLIENTS:
            job = "probe-" + uuid.uuid4().hex[:12]
            folder = output / f"{fault}-{arm}"
            folder.mkdir()
            marker = uuid.uuid4().hex
            cap = 1 if fault == "request-cap" else 6
            print(fault, arm, job, flush=True)
            with (
                simulated(arm, marker, stall=fault == "timeout"),
                serving(
                    Meter(
                        0,
                        "synthetic",
                        MODEL,
                        folder / "meter.jsonl",
                        folder / "ledger.jsonl",
                        0.35,
                        (cap, 4096),
                        [PROMPT],
                    )
                ) as meter,
            ):
                row = remote_trial(
                    host,
                    remote,
                    meter.server_port,
                    job,
                    "terminal_probe",
                    [arm, marker, "no-network", fault],
                    235,
                )
            if row["job"] != job or row["fault"] != fault or row["client"] != arm:
                raise ValueError("wrong trial")
            (folder / "result.json").write_text(json.dumps(row, indent=2))


def verify(folder, arm, fault, binary, seen):
    row = json.loads((folder / "result.json").read_text())
    calls = calls_in_order(folder / "meter.jsonl")
    started = read_lines(folder / "meter.starts")
    paid = [c for c in calls if "reserved_usd" in c]
    if len(paid) != 1 or started != [{"id": paid[0]["id"], "index": 1}]:
        raise ValueError("unexpected upstream requests")
    call = paid[0]
    ledger_check(read_lines(folder / "ledger.jsonl"), paid, 0.35)
    meta = row["metadata"] or {}
    ids = {
        ("job", row["job"]),
        ("result", row["receipt"]),
        ("model", call.get("response_id")),
        ("request", call.get("provider_request_id")),
    }
    if (
        row["client"] != arm
        or row["fault"] != fault
        or row["marker"]
        or row["reward"] != {"reward": 1.0}
        or row["exit"] != 0
        or any(not key for _, key in ids)
        or seen.intersection(ids)
        or meta.get("client") != arm
        or meta.get("binary_sha256") != binary
        or meta.get("instruction_sha256") != digest(PROMPT)
        or meta.get("network_mode") != "no-network"
        or meta.get("package_hosts") != []
        or meta.get("handoff_processes") != 0
        or not meta.get("elapsed_ms")
        or call["model"] != MODEL
        or not call["current_prompt"]
        or call.get("delivered") is not False
        or call.get("disconnected")
        or call.get("calls") != ["exec_command" if arm == "orch" else "bash"]
        or [c["index"] for c in calls] != list(range(1, len(calls) + 1))
    ):
        raise ValueError(f"missing control evidence for {fault}/{arm}")
    if fault == "timeout":
        if (
            len(calls) != 1
            or row["exception"] != "AgentTimeoutError"
            or meta["exit_code"] is not None
        ):
            raise ValueError("no confirmed timeout")
    elif (
        fault != "request-cap"
        or len(calls) < 2
        or any(c.get("rejected") != "request cap" for c in calls[1:])
        or row["exception"]
        or type(meta["exit_code"]) is not int
    ):
        raise ValueError("no confirmed request denial")
    ok = delivered(
        meta,
        row["exit"],
        row["exception"],
        row["marker"],
        calls,
        TIMEOUT_SECONDS if fault == "timeout" else 90,
    )
    if ok:
        raise ValueError("scored an interrupted delivery")
    seen.update(ids)
    return {
        "arm": arm,
        "fault": fault,
        "receipt_sha256": row["receipt"],
        "binary_sha256": binary,
        "elapsed_ms": meta["elapsed_ms"],
        "exit_code": meta["exit_code"],
        "exception": row["exception"],
        "handoff_processes": meta["handoff_processes"],
        "marker": row["marker"],
        "delivery": ok,
        "reward": row["reward"]["reward"],
        "forwarded": len(paid),
        "denied": len(calls) - len(paid),
    }


def summarize(output, inventory):
    targets = json.loads(inventory.read_text())["qualified"]
    clients = next(iter(targets.values()))["clients"]
    if any(t["clients"] != clients for t in targets.values()):
        raise ValueError("inconsistent client digests")
    seen = set()
    return {
        "scope": "Synthetic model and real native clients in isolated Harbor containers. Negative controls only.",
        "timeout_seconds": TIMEOUT_SECONDS,
        "trials": [
            verify(output / f"{fault}-{arm}", arm, fault, clients[arm], seen)
            for fault in FAULTS
            for arm in CLIENTS
        ],
    }


if __name__ == "__main__":
    os.umask(0o077)
    ap = argparse.ArgumentParser(description=__doc__)
    commands = ap.add_subparsers(required=True, dest="command")
    launch = commands.add_parser("run")
    launch.add_argument("host")
    launch.add_argument("remote")
    launch.add_argument("output", type=Path)
    report = commands.add_parser("summarize")
    report.add_argument("output", type=Path)
    report.add_argument("inventory", type=Path)
    args = ap.parse_args()
    if args.command == "run":
        run(args.host, args.remote, args.output)
    else:
        print(json.dumps(summarize(args.output, args.inventory), indent=2))
