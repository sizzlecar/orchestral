"""Natural native confirmation of automatic filename discovery. No prompt overrides."""

import json
import os
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import contract_index as index
import yaml
from contract_index import base, boundary, contract_verification

BINARY = Path("trial-orch").resolve()
ORDER = {case: ("trial",) * 5 for case in ("duration", "tags")}


def register():
    previous = base.ROOT.parent / "reports/2026-12-26-contract-index.json"
    reference = base.read(previous)
    plan = reference["plan"]
    assert all(base.sha(base.ROOT / key) == val for key, val in plan["sources"].items())
    fixtures = {"duration": boundary.setup()["duration"], "tags": base.tags()}
    assert fixtures == plan["fixtures"] and plan["config"] == base.sha(index.CONTROL)
    assert base.sha(Path("settings.json")) == plan["settings"]
    cfg = yaml.safe_load(index.CONTROL.read_bytes())["agent"]
    assert not cfg.get("system_prompt") and not cfg.get("project_references")
    assert base.sha(BINARY) != plan["package"]["executable_sha256"]
    return {
        "prior": base.sha(previous),
        "clients": {"trial": base.sha(BINARY)},
        "diff": base.sha(Path("change.diff")),
        "order": {k: list(v) for k, v in ORDER.items()},
        **{
            k: plan[k]
            for k in (
                "fixtures",
                "model",
                "config",
                "effort",
                "limits",
                "settings",
                "seconds",
                "wall",
                "per_case_usd",
            )
        },
        "sources": {**plan["sources"], Path(__file__).name: base.sha(Path(__file__))},
        "criteria": "Default configuration, no extra prompt. Five fresh sessions per task. Require all ten verified repairs including both mutant checks and grids. Report retrieval timing. Do not substitute prior attempts. No ranking.",
    }


def run(case):
    plan = register()
    assert base.read(base.PLAN) == plan
    settings = base.read(Path("settings.json"))
    tools = {k: Path(v) for k, v in settings["tools"].items()}
    tools["orch"] = BINARY
    base.driver.Trace = index.Trace
    key = base.provider_key()
    start = time.monotonic()
    for i, arm in enumerate(ORDER[case]):
        assert time.monotonic() - start <= base.LIMIT - 90
        folder = Path("live") / case / f"{i}-{arm}"
        base.driver.run(folder, tools, settings["connect_port"], case, "orch", key)
        rows = base.read_lines(folder / "meter/turn-1.jsonl")
        if not rows or any(
            r.get("rejected") or r.get("disconnected") or r.get("estimated_usd") is None
            for r in rows
        ):
            raise ValueError("incomplete meter")
        if not all(r["progress"]["guidance"] for r in rows):
            raise ValueError("missing metadata")


def main():
    if not __debug__:
        raise RuntimeError("enable assertions")
    os.umask(0o077)
    plan = register()
    if sys.argv[1:] == ["--register"]:
        with base.PLAN.open("x") as f:
            json.dump(plan, f, indent=2)
        print(base.sha(base.PLAN))
        return
    if (
        len(sys.argv) != 3
        or base.sha(base.PLAN) != sys.argv[2]
        or base.read(base.PLAN) != plan
    ):
        raise ValueError("check registration")
    if sys.argv[1] == "--live":
        base.check_upstream(base.read(Path("settings.json"))["connect_port"])
        Path("live").mkdir()
        with ProcessPoolExecutor(max_workers=2) as workers:
            list(workers.map(run, ORDER))
    elif sys.argv[1] == "--audit":
        base.ORDERS = ORDER
        base.save(Path("report.json"), contract_verification.audit(plan))
    else:
        raise ValueError("unknown operation")


if __name__ == "__main__":
    main()
