"""Resume a registered development study only before a missing binary ever launched."""

import json
import os
import shutil
import sys
import time
from pathlib import Path

from redraft_study import attempt, delivered, manifest, read, save, sha, tally
from study_receipts import collect, design


def resume(root, old, new, registration, incident):
    meta = design(root)
    ledger = old.parent / "ledger.jsonl"
    frozen = read(registration)
    if (
        meta["panel"] != "nested"
        or frozen != {k: v for k, v in meta.items() if k not in ("started", "config")}
        or frozen != json.loads(json.dumps(manifest(old, new, "nested")))
        or sys.platform != "darwin"
    ):
        raise ValueError("changed campaign")
    report = collect(root, ledger)
    done = report["recorded"]
    order = meta["order"]
    missing = report["missing"]
    if (
        not done
        or not missing
        or len(order) != 80
        or missing != ["-".join(map(str, e)) for e in order[done:]]
    ):
        raise ValueError("need a contiguous unissued suffix")
    interrupted = root / missing[0]
    if any((root / k).exists() for k in missing[1:]):
        raise ValueError("later attempts present")
    turn = interrupted / "turn-1"
    client = order[done][2]
    cfg = read(old if client == "baseline" else new)
    binary = Path(cfg["tools"]["orch"])
    if (
        client not in ("orch", "baseline")
        or {p.name for p in (interrupted / "meter").iterdir()}
        != {"prompts.json", "turn-1.host"}
        or (interrupted / "result.json").exists()
        or (interrupted / "window.json").exists()
        or read(turn / "delta.json")
        or read(turn / "changed.json")
        or (turn / "stdout.txt").read_bytes()
        or not (turn / "stderr.txt")
        .read_text()
        .rstrip()
        .endswith(f"FileNotFoundError: [Errno 2] No such file or directory: '{binary}'")
        or sha(binary) != meta["clients"][client]["sha256"]
    ):
        raise ValueError("unconfirmed pre-launch interruption")
    seen, versions = set(), set()
    for row in report["attempts"]:
        folder = root / f"{row['task']}-{row['repetition']}-{row['arm']}"
        usage = tally(folder / "meter", len(row["turns"]), meta["model"], seen)
        if usage != row["usage"]:
            raise ValueError("changed prefix")
        versions.update(usage["versions"])
    incident.mkdir()
    save(incident / "before.json", report)
    save(
        incident / "incident.json",
        {
            "scope": "Binary missing before native launch. No session or request issued. Retain the entire prefix including client errors. Exclude the interrupted block from timing. No main panel credit.",
            "registration": sha(registration),
            "plan": sha(root / "plan.json"),
            "driver": sha(Path(__file__)),
            "ledger": sha(ledger),
            "ledger_bytes": ledger.stat().st_size,
            "before": sha(incident / "before.json"),
            "stderr": sha(turn / "stderr.txt"),
            "binary": sha(binary),
            "unissued": order[done],
            "resumed": time.time(),
        },
    )
    interrupted.rename(incident / missing[0])
    run_remaining(root, old, new, meta, done, seen, versions)


def run_remaining(root, old, new, meta, done, seen, versions, *, on_disconnect=None):
    for name, rep, arm in meta["order"][done:]:
        if (
            time.time() + 1280 > meta["started"] + meta["wall_seconds"]
            or shutil.disk_usage(root).free < 2**30
        ):
            raise SystemExit("insufficient original time or disk")
        settings = old if arm == "baseline" else new
        client = "orch" if arm == "baseline" else arm
        task = meta["cases"][name]
        folder = root / f"{name}-{rep}-{arm}"
        if folder.exists() or folder.is_symlink():
            raise ValueError("already issued")
        window = {
            "order": [name, rep, arm],
            "start_ns": time.monotonic_ns(),
            "wall": time.time(),
            "load": os.getloadavg(),
            "disk_free": shutil.disk_usage(root).free,
        }
        result = attempt(task, None, folder, settings, client, root / "config.yaml")
        window.update(end_ns=time.monotonic_ns(), load_end=os.getloadavg())
        save(folder / "window.json", window)
        usage = tally(folder / "meter", len(result["turns"]), meta["model"], seen)
        versions.update(usage["versions"])
        result.update(arm=arm, usage=usage, delivered=delivered(folder, task, result))
        save(folder / "result.json", result)
        print(name, rep, arm, result["status"], usage["issues"], flush=True)
        if len(versions) != 1 or result["status"] == "constraint_failed":
            raise SystemExit("inspect evidence before continuing")
        if usage["issues"] == ["missing request identity"] and on_disconnect:
            on_disconnect(folder)
        elif usage["issues"]:
            raise SystemExit("inspect evidence before continuing")


if __name__ == "__main__":
    os.umask(0o077)
    resume(*map(Path, sys.argv[1:]))
