"""One paired replacement of local Python repairs under the original stage budget."""

import argparse
import json
import os
import re
import shutil
import sys
from collections import Counter
from pathlib import Path

import exercises
import holdout_checks
import python_cache_controls
from exercise_receipts import collect, read
from exercises import holdout, save, sha
from holdout_batch import GRADER
from score import read_lines

REPORTS = Path(__file__).resolve().parents[1] / "reports"


def claim(prior, registration):
    """The one replay entitlement belongs to the prior panel, not an output path."""
    original = prior.resolve()
    marker = original.with_name(original.name + ".repair-replacement")
    with marker.open("x") as stream:
        print(registration, file=stream)


def launch(argv, root, logs, home, timeout):
    # Only single-turn writable exercises are eligible. The normal wrapper,
    # workspace recorder, CLI arguments and capture policy all stay in effect.
    python_cache_controls.isolate(root)
    return exercises.run_client(argv, root, logs, home, timeout)


def artifact(key, initial, path):
    parts = Path(key)
    if (
        key in initial
        or parts.is_absolute()
        or ".." in parts.parts
        or parts.as_posix() != key
    ):
        raise ValueError("preexisting or invalid file")
    if key in {
        ".pytest_cache/README.md",
        ".pytest_cache/CACHEDIR.TAG",
        ".pytest_cache/.gitignore",
        ".pytest_cache/v/cache/nodeids",
        ".pytest_cache/v/cache/lastfailed",
        ".pytest_cache/v/cache/stepwise",
    }:
        return "pytest"
    match = re.fullmatch(r"(.+)\.cpython-\d+(-pytest-[\d.]+)?\.pyc", parts.name)
    if (
        match
        and parts.parent.name == "__pycache__"
        and str(parts.parent.parent / (match.group(1) + ".py")) in initial
        and path.read_bytes()[:4] == bytes.fromhex("cb0d0d0a")
    ):
        return "bytecode"
    raise ValueError("other out-of-scope change")


def evidence(root, rows, checks, affected):
    groups = set()
    rejected, artifacts = Counter(), Counter()
    for row, probe in zip(rows, checks, strict=True):
        key = (row["task"], row["repetition"], row["client"])
        attempt = root / "-".join(map(str, key))
        turn = attempt / f"turn-{probe['turn']}"
        if (
            tuple(probe[k] for k in ("task", "repetition", "client")) != key
            or row["result_digest"] != probe["result_sha256"]
            or probe["delivery"] != row["delivered_within_limits"]
            or sha(turn / "delta.json") != probe["delta_sha256"]
        ):
            raise ValueError("changed independent evidence")
        if key[0] not in affected:
            continue
        initial = read(attempt / "initial.json")
        generated = Counter()
        for k, entry in read(turn / "delta.json").items():
            path = turn / "files" / k
            if path.resolve() != path or not entry or sha(path) != entry["sha256"]:
                raise ValueError("changed candidate file")
            if not (k.startswith(("src/", "more_itertools/")) and k.endswith(".py")):
                generated[artifact(k, initial, path)] += 1
        violation = probe["verification"].get("violation")
        if violation != ("changed outside library" if generated else None):
            raise ValueError("scope rejection not explained by cache writes")
        if generated:
            rejected[key[2]] += 1
            groups.add(key[:2])
            artifacts.update(generated)
    if groups != {(name, rep) for name in affected for rep in range(1, 6)}:
        raise ValueError("replacement would repeat unaffected triplets")
    return {
        "groups": len(groups),
        "scope_rejected": dict(rejected),
        "artifacts": dict(artifacts),
    }


def amendment(root, original, checks, folder, stage):
    root = root.resolve()
    controls_path = REPORTS / "2026-12-23-python-cache-controls.json"
    controls = read(controls_path)
    observer = read(REPORTS / "2026-12-23-b-observer.json")
    meta = read(original)
    spec = meta["campaign"]
    continuation = spec["continuation"]
    baseline = read(stage)
    if (
        sha(original) != observer["plan"]
        or sha(stage) != spec["contract"]["stage_a"]
        or baseline["python"] != sha(Path(sys.executable))
        or baseline["effort"] != "medium"
        or baseline["native"] != continuation["original_sources"]
        or spec["contract"]["sources"]
        != {**baseline["native"], **observer["observer_sources"]}
        or any(
            baseline[k] != spec[k] for k in ("model", "clients", "client_cargo_sha256")
        )
        or "cache_replacement" in spec
        or controls["controls"] != sha(Path(python_cache_controls.__file__))
        or controls["holdout"] != exercises.HOLDOUT
        or controls["grader"] != GRADER
        or sha(Path(holdout_checks.__file__)) != GRADER
        or controls["reference_all_passed"] != 24
        or controls["broken_all_F2P_failed"] != 24
        or controls["cache_only_rejections"] != 5
        or controls["extra_files_after"] != [0] * 5
    ):
        raise ValueError("missing proof, changed controls or previous replacement")
    cases = holdout(folder)
    receipt = collect(root, folder, original)
    independent = read(checks)
    if (
        not receipt["metering_complete"]
        or receipt["recorded"] != 240
        or independent["registration"] != receipt["registration"]
        or independent["plan_digest"] != receipt["plan_digest"]
        or independent["grader"] != GRADER
        or independent["unresolved"]
        or independent["holdout"] != exercises.HOLDOUT
    ):
        raise ValueError("incomplete original evidence")
    names = [name for name in meta["limits"] if cases[name]["mode"] == "repair"]
    if (
        len(names) != 8
        or any(
            len(cases[n]["turns"]) != 1 or cases[n].get("family") in exercises.READ_ONLY
            for n in names
        )
        or any(meta["order"][i][0] in names for i in observer["replace_positions"])
    ):
        raise ValueError("unexpected or already repeated repair group")
    proof = evidence(root, receipt["attempts"], independent["attempts"], names)
    meta["order"] = [v for v in meta["order"] if v[0] in names]
    meta["limits"] = {n: meta["limits"][n] for n in names}
    previous = spec.pop("continuation")["exposure"]
    ledger = root / "ledger.jsonl"
    exposure = {
        "started": previous["started"],
        "requests": previous["requests"]
        + sum(e["phase"] == "reserve" for e in read_lines(ledger)),
        "usd": round(previous["usd"] + receipt["estimated_usd"], 9),
    }
    spec["cache_replacement"] = {
        "original": sha(original),
        "original_checks": sha(checks),
        "original_ledger": sha(ledger),
        "original_plan": receipt["plan_digest"],
        "controls": sha(controls_path),
        "guard": sha(Path(__file__)),
        "grader": GRADER,
        "exposure": exposure,
        "overall_request_cap": spec["max_requests"],
        **proof,
    }
    spec["max_requests"] = sum(meta["limits"][name][1] for name, _, _ in meta["order"])
    if (
        exposure["requests"] + spec["max_requests"]
        > spec["cache_replacement"]["overall_request_cap"]
    ):
        raise ValueError("insufficient remaining request budget")
    return meta


def total_exposure(meta, report):
    spec = meta["campaign"]
    repair = spec["cache_replacement"]
    prior = repair["exposure"]
    requests = prior["requests"] + sum(
        row["usage"]["observed"]["requests"] for row in report["attempts"]
    )
    usd = round(prior["usd"] + report["estimated_usd"], 9)
    if requests > repair["overall_request_cap"] or usd > spec["usd_cap"]:
        raise ValueError("exceeded original budget")
    return {"requests": requests, "estimated_usd": usd}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("prior", "registered", "checks", "holdout", "stage", "output"):
        parser.add_argument(arg, type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    meta = amendment(args.prior, args.registered, args.checks, args.holdout, args.stage)
    args.output.mkdir()
    for n in meta["campaign"]["config"]:
        config = f"config-{n}.yaml"
        shutil.copyfile(args.registered.parent / config, args.output / config)
    save(args.output / "plan.json", meta)
    print(json.dumps(meta["campaign"]["cache_replacement"], indent=2))
