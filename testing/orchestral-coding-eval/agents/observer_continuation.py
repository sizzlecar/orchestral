"""Continue a stopped local B rotation after proving an OpenCode observer mismatch."""

import argparse
import hashlib
import json
import os
import shutil
import sys
from pathlib import Path

from exercise_stage import match_registration, reconcile
from exercises import save, sha
from meter import digest, quoted_argument
from parallel_schedule import streams
from score import read_lines, turn_paths
from session import session_trace

OBSERVERS = ("native.py", "meter.py", "session.py")


def read(path):
    return json.loads(path.read_text())


def partition(order, finished, issued):
    """Every lane has a completed prefix. Void the sole interrupted triplet."""
    if len(issued - finished) != 1 or not finished <= issued:
        raise ValueError("expected one interrupted observation")
    (failed,) = issued - finished
    for lane in streams(order):
        prefix = lane[: len(issued.intersection(lane))]
        if set(prefix) != issued.intersection(lane) or (
            failed in lane and prefix[-1:] != [failed]
        ):
            raise ValueError("non-prefix execution")
    if issued - set(range(len(order))) or order[failed][2] != "opencode":
        raise ValueError("unknown interrupted observation")
    group = set(range(failed // 3 * 3, failed // 3 * 3 + 3))
    return failed, sorted(issued & group), sorted(finished - group)


def prove(folder):
    meter = folder / "meter"
    (prompt,) = read(meter / "prompts.json")
    _, users, _, _ = session_trace("opencode", folder / "home", None, meter)
    encoded = quoted_argument(prompt)
    calls = read_lines(meter / "turn-1.jsonl")
    if (
        '"' not in prompt
        or (folder / "turn-1/prompt.txt").read_text() != prompt
        or users != [encoded]
        or (meter / "turn-1.session").exists()
        or not calls
        or not all(
            r.get("current_prompt") is False and digest(encoded) in r["user_digests"]
            for r in calls
        )
        or "ValueError: native user instructions differ"
        not in (folder / "turn-1/stderr.txt").read_text(errors="replace").splitlines()
    ):
        raise ValueError("unproven observer problem")
    return len(calls)


def fingerprint(folder):
    # Preserve the original private evidence, excluding mutable client caches.
    paths = [folder / name for name in ("window.json", "initial.json", "result.json")]
    for directory in [folder / "meter", *folder.glob("turn-*")]:
        paths.extend(f for f in directory.rglob("*") if f.is_file())
    return digest(
        json.dumps([(str(f.relative_to(folder)), sha(f)) for f in sorted(paths)])
    )


def amendment(prior, original, stage):
    meta = read(original)
    old = read(prior / "plan.json")
    spec = meta["campaign"]
    identity = match_registration(old, original)
    previous = spec["contract"]["sources"]
    baseline = read(stage)
    if (
        "continuation" in spec
        or not meta["holdout"]
        or sha(stage) != spec["contract"]["stage_a"]
        or baseline["native"] != previous
        or baseline["python"] != sha(Path(sys.executable))
        or baseline["scope"] != "stage A"
        or baseline["effort"] != "medium"
        or any(
            baseline[k] != spec[k] for k in ("clients", "model", "client_cargo_sha256")
        )
        or read(prior / "parallel.json")["registration"] != identity
    ):
        raise ValueError("different baseline or repeated recovery")
    order = meta["order"]
    dirs = [prior / f"{n}-{r}-{c}" for n, r, c in order]
    issued = {i for i, d in enumerate(dirs) if d.exists()}
    finished = {i for i, d in enumerate(dirs) if (d / "window.json").is_file()}
    if read(prior / "parallel-stop.json") != {
        "planned": len(order),
        "finished": sorted(finished),
    }:
        raise ValueError("unverified stop marker")
    failed, voided, retained = partition(order, finished, issued)
    count = prove(dirs[failed])
    calls = {}
    excluded = set()
    for i in sorted(issued):
        for path in turn_paths(dirs[i]):
            rows = [r for r in read_lines(path) if "reserved_usd" in r]
            if not rows or sorted(r["id"] for r in rows) != sorted(
                r["id"] for r in read_lines(path.with_suffix(".starts"))
            ):
                raise ValueError("unreconciled starts")
            for r in rows:
                if r["id"] in calls:
                    raise ValueError("duplicate charge")
                calls[r["id"]] = r
                if i in voided:
                    excluded.add(r["id"])
    ledger = prior / "ledger.jsonl"
    reservations = [
        row["id"] for row in read_lines(ledger) if row["phase"] == "reserve"
    ]
    if set(reservations) != calls.keys():
        raise ValueError("unmatched prior charges")
    total = reconcile(ledger, [calls[k] for k in reservations], spec["usd_cap"])
    prefix = b"".join(
        line
        for line in ledger.read_bytes().splitlines(keepends=True)
        if json.loads(line)["id"] not in excluded
    )
    spec["contract"]["sources"] = {
        **previous,
        **{k: sha(Path(__file__).with_name(k)) for k in OBSERVERS},
    }
    spec["continuation"] = {
        "original": identity,
        "original_sources": previous,
        "ledger": sha(ledger),
        "admitted_ledger": hashlib.sha256(prefix).hexdigest(),
        "prior_requests": len(calls),
        "prior_usd": total,
        "mismatched_requests": count,
        "voided": voided,
        "retained": {str(i): fingerprint(dirs[i]) for i in retained},
        "exposure": {
            "started": old["campaign"]["started"],
            "requests": len(excluded),
            "usd": sum(calls[k]["estimated_usd"] for k in sorted(excluded)),
        },
        "observer_guard": sha(Path(__file__)),
    }
    return meta, prefix


def restore(prior, root, campaign, meta, prefix):
    kept = meta["campaign"]["continuation"]["retained"]
    for k in kept:
        name = "-".join(map(str, meta["order"][int(k)]))
        shutil.copytree(prior / name, root / name, symlinks=True)
    with campaign.ledger.open("xb") as ledger:
        ledger.write(prefix)


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for k in ("prior", "original", "stage", "output"):
        parser.add_argument(k, type=Path)
    args = parser.parse_args()
    meta, _ = amendment(args.prior, args.original, args.stage)
    args.output.mkdir()
    for n in meta["campaign"]["config"]:
        config = f"config-{n}.yaml"
        shutil.copyfile(args.original.parent / config, args.output / config)
    save(args.output / "plan.json", meta)
    info = meta["campaign"]["continuation"]
    print(
        json.dumps(
            {
                **info,
                "retained": len(info["retained"]),
                "plan": sha(args.output / "plan.json"),
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
