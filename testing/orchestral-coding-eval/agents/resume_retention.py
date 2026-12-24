"""Replay historical exchanges locally with two builds against a common reference."""

import argparse
import subprocess
import tempfile
from collections import Counter
from pathlib import Path

from a_replacement import attempt_dir
from exercise_receipts import read
from exercises import HERE, save, sha
from resume_history import capture
from resume_recovered import locations

PANEL = HERE.parent / "reports/2026-12-24-resume-recovered.json"


def compare(reference, shot):
    old = set(reference["deferred"])
    new = set(shot["deferred"])
    return {"restored": sorted(old - new), "displaced": sorted(new - old)}


def replay(root, recovery, settings, previous, candidate):
    plan = read(root / "plan.json")
    panel = read(PANEL)
    observations = panel["observations"]
    if (
        sha(root / "plan.json") != panel["registration"]
        or sha(settings) != plan["settings"]["orch"]
        or sha(previous) == sha(candidate)
        or len(observations) != 80
    ):
        raise ValueError("different study or identical builds")
    entries = locations(root, plan, (recovery, panel["recovery"]["replacement"]))
    instructions = subprocess.check_output(["git", "show", plan["base"] + ":AGENTS.md"])
    builds = {"previous": previous, "candidate": candidate}
    counts = {k: Counter() for k in builds}
    rows = []
    with tempfile.TemporaryDirectory() as tmp:
        for name, binary in builds.items():
            config = read(settings)
            config["tools"]["orch"] = str(binary.resolve())
            config["identities"]["orch"]["sha256"] = sha(binary)
            save(Path(tmp) / name, config)
        for (source, local, key, item), obs in zip(entries, observations, strict=True):
            if item["order"] != [obs["task"], obs["repetition"], obs["arm"]]:
                raise ValueError("different order")
            if obs["arm"] not in ("baseline", "orch"):
                continue
            folder = attempt_dir(source, local, key)
            if (
                sha(folder / "result.json") != obs["result"]
                or item["result"] != obs["result"]
            ):
                raise ValueError("changed receipt")
            cfg = source / "jobs/agent-config.yaml"
            width = len(str(cfg.parent.resolve() / "workspace").encode())
            reference = obs["replay"]["before"]
            row = {"order": item["order"], "reference": reference}
            for name in builds:
                shot = capture(folder, Path(tmp) / name, cfg, instructions, width)
                delta = compare(reference, shot)
                row[name] = {**shot, **delta}
                counts[name].update(
                    histories=1,
                    calls=shot["visible_calls"],
                    restored=len(delta["restored"]),
                    displaced=len(delta["displaced"]),
                )
            rows.append(row)
    if len(rows) != 40:
        raise ValueError("incomplete history replay")
    return {
        "scope": "Local projection only. Compare against the frozen build without transport correction. No token, cost or task verdict.",
        "source": sha(PANEL),
        "driver": sha(Path(__file__)),
        "builds": {k: sha(v) for k, v in builds.items()},
        "counts": counts,
        "rows": rows,
    }


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    for arg in ("root", "recovery", "settings", "previous", "candidate", "output"):
        ap.add_argument(arg, type=Path)
    args = vars(ap.parse_args())
    out = args.pop("output")
    if out.exists():
        ap.error("use a new output")
    save(out, replay(**args))
