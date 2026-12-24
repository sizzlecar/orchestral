"""One paired replacement after a proven proxy fault. Original deadline and ledger stay in effect."""

import hashlib
import os
import sys
import time
from collections import Counter
from pathlib import Path

from exercise_receipts import read
from exercises import HERE, save, sha
from native import provider_key
from native_evidence import ledger_check
from remaining_checks import CAP, EARLY_ARMS, EARLY_ORDER, run
from remaining_review import inspect
from score import calls_in_order, read_lines

ORIGINAL = "10d1494816222a8a4b2a97b3aeaab157718c6206f16e58afbeb5181af05eca04"
START = "e12294a966505f8f3ed418b07a3abc155aa4a2f4c6fbc42a1872268029ae694b"
PREFIX = "9a89aefacade62fddc783c7d932453e7425b11db3d93acf4bfd8c1771160c16a"
LOG = "652d607ab2101a9a2a4ee196e0cf05b1f854391686a938e59363f30ad67eba96"
CUT = 4


def exposure(ledger, raw, pending):
    prior = ledger.read_bytes()[:2681]
    events = read_lines(ledger)
    key = pending["id"]
    if (
        hashlib.sha256(prior).hexdigest() != PREFIX
        or events[32] != {"id": key, "phase": "reserve", "usd": pending["reserved_usd"]}
        or sum(e["id"] == key for e in events) != 1
        or any(r["id"] == key for r in raw)
        or len(raw) > 160
        or not 0 < pending["reserved_usd"] < CAP
    ):
        raise ValueError("changed exposure")
    return ledger_check(events[:32] + events[33:], raw, CAP - pending["reserved_usd"])


def process(work, amendment, output, settings=None, config=None):
    live = work / "live"
    dest = work / "paired"
    ledger = live / "ledger.jsonl"
    reg = read(amendment)
    original = read(live / "plan.json")
    broken = live / "variant-1-notice"
    incident = broken / "meter/turn-1.jsonl"
    records = calls_in_order(incident)
    gap = records[0]
    if (
        sha(live / "plan.json") != ORIGINAL
        or sha(live / "start.json") != START
        or sha(incident) != LOG
        or [x["rejected"] for x in records]
        != ["RemoteDisconnected", *(["ValueError"] * 3)]
        or any("reserved_usd" in r for r in records[1:])
        or read_lines(incident.with_suffix(".starts"))
        != [{"index": 1, "id": gap["id"]}]
        or read(broken / "initial.json") != read(broken / "final.json")
        or (broken / "result.json").exists()
        or reg["original"] != ORIGINAL
        or reg["proxy"] != sha(HERE / "remaining_checks.py")
        or reg["driver"] != sha(Path(__file__))
        or any(
            sha(HERE / k) != v
            for k, v in original["sources"].items()
            if k != "remaining_checks.py"
        )
        or original["order"] != EARLY_ORDER
        or original["cap"] != CAP
        or EARLY_ORDER[4:6] != [["variant", 1, "notice"], ["variant", 1, "early"]]
        or any((live / "-".join(map(str, entry))).exists() for entry in EARLY_ORDER[5:])
    ):
        raise ValueError("unexpected original panel or failure")
    start = read(live / "start.json")["wall"]
    suffix = settings is not None
    if suffix:
        options = read(settings)
        if (
            sha(ledger) != PREFIX
            or sha(config) != original["config"]
            or options["identities"]["orch"] != original["client"]
            or read(work / "after-fix/plan.json")
            != original
            | {"sources": original["sources"] | {"remaining_checks.py": reg["proxy"]}}
        ):
            raise ValueError("settings changed")
        key = provider_key()
    seen, sessions, roots = set(), set(), set()
    trials, raw = [], []
    totals = {a: Counter() for a in EARLY_ARMS}
    for i, (name, rep, arm) in enumerate(EARLY_ORDER):
        if i == CUT:
            if suffix:
                exposure(ledger, raw, gap)
                dest.mkdir()
                save(
                    dest / "start.json",
                    {"registration": sha(amendment), "wall": time.time()},
                )
            if read(dest / "start.json")["registration"] != sha(amendment):
                raise ValueError("recovery changed")
        folder = (live if i < CUT else dest) / f"{name}-{rep}-{arm}"
        if suffix and i >= CUT:
            if (
                folder.exists()
                or folder.is_symlink()
                or time.time() + 190 > start + original["wall_seconds"]
            ):
                raise SystemExit("original deadline or attempted trial")
            run(folder, options, config, name, arm, key, ledger)
        row, log = inspect(folder, name, arm, seen)
        proof = read(folder / "meter/turn-1.session")
        if proof["session"] in sessions or proof["workspace_sha256"] in roots:
            raise ValueError("reused client state")
        sessions.add(proof["session"])
        roots.add(proof["workspace_sha256"])
        trials.append({"case": name, "rep": rep, "arm": arm, **row})
        raw.extend(log)
        totals[arm].update(
            {
                k: row[k]
                for k in (
                    "primary",
                    "behavior",
                    "delivered",
                    "in_scope",
                    "requests",
                    "uncached",
                    "output",
                    "usd",
                )
            }
        )
        if suffix and i >= CUT:
            print(name, rep, arm, row["behavior"], row["primary"], flush=True)
        if not row["in_scope"]:
            raise ValueError("inspect out of scope modification")
    estimate = exposure(ledger, raw, gap)
    if suffix:
        save(dest / "finish.json", {"wall": time.time()})
    if not 0 < read(dest / "finish.json")["wall"] - start <= original["wall_seconds"]:
        raise ValueError("original deadline exceeded")
    save(
        output,
        {
            "scope": original["scope"],
            "original": ORIGINAL,
            "amendment": sha(amendment),
            "ledger": sha(ledger),
            "voided": {
                "log": LOG,
                "local_rejections": 3,
                "reserved_unsettled_usd": gap["reserved_usd"],
            },
            "settled_estimated_usd": estimate,
            "issued_including_void": len(raw) + 1,
            "total_estimated_usd": None,
            "arms": totals,
            "trials": trials,
        },
    )


if __name__ == "__main__":
    os.umask(0o077)
    process(*map(Path, sys.argv[1:]))
