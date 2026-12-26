"""One interleaved trial per packaged client and workload, no reruns."""

import argparse
import os
import shutil
import time
from pathlib import Path

from exercise_receipts import read
from exercise_stage import Campaign
from exercises import HERE, attempt, limits, practice, save, sha, tally
from meter import check_upstream
from report_triplet import REG

ORDER = [["D11", client] for client in ("pi", "current", "prior", "opencode")] + [
    ["D12", client] for client in ("opencode", "prior", "current", "pi")
]
CAPS = {"prior": 0.10, "current": 0.22}
DURATION = 5400
BINARIES = {
    "prior": "6084f0839e41efad0067cccd2070b3b2c4cfab2d99cf55f5104dbc0145e2bc12",
    "current": "26e9d177ea4b616c3512d68a842fcd3d02817ee11875598fcb828c7b29f5f9b8",
}


def session(label):
    return (
        "prior" if label == "prior" else "current",
        "orch" if label in BINARIES else label,
    )


def register(root, ref, executables):
    assert sha(ref / "registration.json") == REG
    base = read(ref / "registration.json")
    assert sha(ref / "settings.json") == base["settings"]
    for key, val in base["sources"].items():
        assert sha(HERE / key) == val
    assert (
        sha(ref / "live/config-32.yaml")
        == read(ref / "live/plan.json")["campaign"]["config"]["32"]
    )
    cfg = root / "config-32.yaml"
    if not cfg.exists():
        shutil.copyfile(ref / "live/config-32.yaml", cfg)
    assert sha(cfg) == sha(ref / "live/config-32.yaml")
    start = time.monotonic()
    clients = {}
    settings = {}
    campaigns = {}
    for key, binary in executables.items():
        assert sha(binary) == BINARIES[key]
        data = read(ref / "settings.json")
        data["cap"] = CAPS[key]
        data["tools"]["orch"] = str(binary)
        data["identities"]["orch"]["sha256"] = sha(binary)
        settings[key] = root / key / "settings.json"
        if not settings[key].exists():
            settings[key].parent.mkdir()
            save(settings[key], data)
        assert read(settings[key]) == data
        campaigns[key] = Campaign({32: settings[key]}, DURATION, start=start)
        campaigns[key].verify_binaries()
        clients[key] = data["identities"]["orch"]
        for arm in ("pi", "opencode"):
            clients[arm] = data["identities"][arm]
    limits_list = base["limits"]
    assert all(list(limits(practice.TASKS[n])) == limits_list for n, _ in ORDER)
    plan = {
        "scope": "Two published D performance tasks, one trial per client per task. Compare the package before Python cache isolation against the current package and peers. No retries, ranking or stage credit.",
        "decision": "Audit delivery, user-file preservation, independent behavior, nine paired timings per size. Separately record reproducible benchmark materials and actual measured evidence. Diagnose cache cleanup, blocked actions, request count and provider time. No inference of reliable speedup from individual samples.",
        "clients": clients,
        "order": ORDER,
        "model": base["model"],
        "effort": base["effort"],
        "limits": limits_list,
        "caps": CAPS,
        "wall": DURATION,
        "settings": {k: sha(p) for k, p in settings.items()},
        "config": sha(cfg),
        "sources": {
            k: sha(HERE / k)
            for k in (
                *base["sources"],
                Path(__file__).name,
                "practice_checks.py",
                "performance_review.py",
                "score.py",
                "../practice/practice.py",
                "../practice/check.py",
                "../practice/fixtures/dedup.py",
                "../practice/fixtures/windows.py",
            )
        },
    }
    return plan, settings, campaigns


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("reference", "prior", "current", "root"):
        p.add_argument(name, type=Path)
    p.add_argument("--live")
    args = p.parse_args()
    os.umask(0o077)
    root = args.root.resolve()
    if not args.live:
        root.mkdir()
    plan, settings, campaigns = register(
        root,
        args.reference,
        {"prior": args.prior.resolve(), "current": args.current.resolve()},
    )
    reg = root / "plan.json"
    if not args.live:
        save(reg, plan)
        print(sha(reg))
        return
    assert sha(reg) == args.live and read(reg) == plan
    check_upstream(None)
    seen = set()
    for name, label in ORDER:
        group, client = session(label)
        campaign = campaigns[group]
        task = practice.TASKS[name]
        folder = root / f"{name}-{label}"
        result = attempt(
            task,
            None,
            folder,
            settings[group],
            client,
            root / "config-32.yaml",
            campaign=campaign,
        )
        usage = tally(folder / "meter", 1, plan["model"], seen)
        result["usage"] = usage
        save(folder / "result.json", result)
        print(
            name,
            label,
            result["status"],
            result["turns"][0]["elapsed_ms"],
            campaign.spent,
            flush=True,
        )
        assert not usage["issues"]


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    main()
