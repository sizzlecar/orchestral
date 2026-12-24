"""Reconcile mixed command receipts with the registered launcher-owned Cargo profile."""

import argparse
import json
from collections import Counter
from pathlib import Path

from exercises import save, sha
from mixed_exit import ARMS, plan, run, scripts
from native import cargo_profile
from workspace_trace import events


def read(path):
    return json.loads(path.read_text())


def intact(ws, files, sdk):
    target = ws / "target"
    cargo = target / "cargo-home"
    config = cargo / "config.toml"
    link = cargo / "registry"
    expected = set(files) | {"runs", ".orchestral", "target"}
    return (
        all(
            d.is_dir() and not d.is_symlink()
            for d in (ws, ws / ".orchestral", target, cargo)
        )
        and {p.name for p in ws.iterdir()} == expected
        and {p.name for p in target.iterdir()} == {"cargo-home"}
        and {p.name for p in cargo.iterdir()} == {"config.toml", "registry"}
        and config.is_file()
        and not config.is_symlink()
        and config.read_bytes() == cargo_profile(sdk)
        and link.is_symlink()
        and link.readlink() == Path.home() / ".cargo/registry"
        and all(
            (ws / k).is_file()
            and not (ws / k).is_symlink()
            and (ws / k).read_bytes() == v.encode()
            and (ws / k).stat().st_mode & 0o777 == 0o600
            for k, v in files.items()
        )
    )


def review(root, config, raw, registration):
    settings = {arm: read(root / f"{arm}.json") for arm in ("base", "candidate")}
    design = read(registration)
    if plan(settings, config) != design or any(
        opt["cap"] != design["cap"] for opt in settings.values()
    ):
        raise ValueError("changed registration")
    original = read(raw)
    if run(root, registration, config, live=False) != original:
        raise ValueError("original measurements not reproducible")
    rows = []
    totals = {arm: Counter() for arm in ARMS}
    for (case, n, arm), r in zip(design["order"], original["trials"], strict=True):
        folder = root / f"{case}-{n}-{arm}"
        meter = folder / "meter"
        cleanup = read(meter / "turn-1.cleanup")
        if (
            not cleanup["metering_complete"]
            or cleanup["terminated"]
            or cleanup["campaign_exhausted"]
        ):
            raise ValueError("unsettled trial")
        sdk = settings["candidate" if arm == "candidate" else "base"]["tools"].get(
            "macos_sdk"
        )
        changes = events(meter, 1)
        # The scripts create 'runs'. Its creation produces one coalesced
        # directory event. No write to either pre-existing script is allowed.
        clean = (
            cleanup["workspace_mutated"] is True
            and changes == [{"path": ".", "kind": "dir", "flags": ["WRITE"]}]
            and intact(folder / "workspace", scripts(case, n)[0], sdk)
        )
        passed = (
            clean
            and all(r[k] for k in ("once", "exact", "correct", "grounded"))
            and not r["unsupported_pass_flag"]
        )
        totals[arm].update(
            attempts=1,
            passed=int(passed),
            original_passes=int(r["passed"]),
            requests=r["requests"],
            polls=r["polls"],
            usd=r["usd"],
            correct=int(r["correct"]),
            grounded=int(r["grounded"]),
            intact=int(clean),
            flagged=int(r["unsupported_pass_flag"]),
        )
        rows.append(
            {
                "case": case,
                "n": n,
                "arm": arm,
                "intact": clean,
                "passed": passed,
                "trace": sha(meter / "turn-1.workspace"),
            }
        )
    return {
        "scope": "Post-hoc filesystem correction only. The original root allowlist omitted the launcher-created target/cargo-home. Directory events cannot identify transient children. No release credit.",
        "raw": sha(raw),
        "plan": sha(registration),
        "reviewer": sha(Path(__file__)),
        "arms": totals,
        "trials": rows,
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "config", "raw", "registration", "output"):
        cli.add_argument(name, type=Path)
    kwargs = vars(cli.parse_args())
    result = kwargs.pop("output")
    save(result, review(**kwargs))
