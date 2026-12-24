"""Close a failed whole-block replacement without credit or a second replay."""

import json
import sys
from pathlib import Path

from a_receipts import read, stopped
from a_replacement import attempt_dir
from exercises import sha
from recovered_rotation import check_window
from score import read_lines, turn_paths
from sleep_recovery import audit, local_plan, partitions, trace_failure


def close(kind, root, registered, directory):
    proof = audit(kind, root, registered, directory)
    plan = read(registered)
    output = root.parent / "sleep-recovery"
    folder = output / "0"
    reg = read(folder / "recovery.json")
    done = read(folder / "exit.json")
    ledger = output / "settings/ledger.jsonl"
    original = directory / f"{kind}-ledger.jsonl"
    group = partitions(plan, proof["recovery_order"])[0]
    local, _ = local_plan(plan, group, reg["remaining_seconds"])
    start = (root / "plan.json").stat().st_mtime
    check_window(
        start,
        start + plan["wall_seconds"],
        reg["launched"],
        reg["remaining_seconds"],
        done["finished"],
    )
    if (
        proof != read(output / "incident.json")
        or reg["order"] != group
        or reg["original"] != proof["registration"]
        or reg["ledger_before"] != sha(original)
        or not ledger.read_bytes().startswith(original.read_bytes())
        or reg["driver"] != sha(Path(__file__).with_name("sleep_recovery.py"))
        or read(folder / "plan.json") != local
        or done["ledger_after"] != sha(ledger)
        or done["ledger_bytes"] != ledger.stat().st_size
        or done["runner_exit"] != 1
        or (output / "1").exists()
    ):
        raise ValueError("unexpected continuation")
    stop = stopped(folder / "jobs", local, ledger)["stop"]
    attempt = attempt_dir(folder, local, local["order"][0])
    paths = turn_paths(attempt)
    if (
        stop["completed"] != 0
        or stop["request_starts"] != 3
        or stop["denied"]
        or read(attempt / "result.json")["status"] != "infrastructure_error"
        or len(paths) != 1
    ):
        raise ValueError("replacement did not stop at first attempt")
    events = read_lines(ledger)
    holds = events[len(read_lines(original)) :]
    errors = ("OSError", "OSError", None)
    trace_failure(paths[0], holds, errors)
    count = proof["stop"]["request_starts"] + len(holds)
    reserved = round(proof["held_usd"] + sum(r["usd"] for r in holds), 10)
    if (
        count != len({r["id"] for r in events})
        or count > plan["max_requests"]
        or proof["known_usd"] + reserved > plan["usd_cap"]
    ):
        raise ValueError("bad continuation budget")
    return {
        "scope": "Incomplete. One replacement interrupted in the same logical block. No further replay, task credit or total fee inferred.",
        "registration": proof["registration"],
        "power": proof["power"],
        "driver": reg["driver"],
        "original_stop": proof["stop"],
        "incident": sha(output / "incident.json"),
        "position": group[0][:2],
        "first_client": group[0][2],
        "original_errors": proof["errors"],
        "replacement_errors": list(errors),
        "replacement_result": sha(attempt / "result.json"),
        "replacement_plan": sha(folder / "recovery.json"),
        "ledger": sha(ledger),
        "request_starts": count,
        "known_usd": proof["known_usd"],
        "held_usd": reserved,
        "total_usd": None,
        "pending_slots": len(plan["clients"]),
        "unstarted_slots": len(proof["recovery_order"]) - len(plan["clients"]),
    }


if __name__ == "__main__":
    print(json.dumps(close(sys.argv[1], *map(Path, sys.argv[2:])), indent=2))
