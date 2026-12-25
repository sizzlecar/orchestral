"""Native diagnostic of early documentation discovery using filenames only."""

import json
import os
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import boundary_repairs as boundary
import contract_batch as base
import contract_verification
import yaml

CONTROL = Path("base.yaml").resolve()
TRIAL = Path("index.yaml").resolve()
FIELD = "project_documentation"


def catalog(case):
    return json.dumps(
        {
            FIELD: sorted(
                name
                for name in base.driver.fixture(case)
                if name.endswith((".md", ".rst", ".txt"))
            )
        },
        separators=(",", ":"),
    )


class Trace(base.Observation):
    def observe(self, body):
        summary = super().observe(body)
        case = self.server.evidence.parents[2].name
        system = [m for m in body["input"] if m.get("role") == "system"]
        assert all(
            base.MARKERS[case] not in str(m)
            for m in body["input"]
            if m.get("type") != "function_call_output"
            and m.get("role") in ("system", "user")
        )
        summary["guidance"] = any(catalog(case) in str(m) for m in system)
        return summary


def register(create=False):
    fixtures = {"duration": boundary.setup()["duration"], "tags": base.tags()}
    assert catalog("duration") == catalog("tags")
    config = yaml.safe_load(CONTROL.read_bytes())
    assert not config["agent"].get("project_references") and not config["agent"].get(
        "system_prompt"
    )
    config["agent"]["system_prompt"] = catalog("duration")
    if create:
        with TRIAL.open("x") as f:
            yaml.safe_dump(config, f)
    assert yaml.safe_load(TRIAL.read_bytes()) == config
    settings = base.read(Path("settings.json"))
    package = base.read(
        base.ROOT.parent / "reports/2026-12-26-candidate-page-recovery.json"
    )["package"]
    assert package["executable_sha256"] == base.sha(Path("orch"))
    previous = base.read(base.ROOT.parent / "reports/2026-12-26-contract-host.json")[
        "plan"
    ]
    assert fixtures == previous["fixtures"] and base.sha(CONTROL) == previous["config"]
    assert settings["model"] == previous["model"] == base.driver.MODEL
    assert all(base.sha(base.ROOT / n) == h for n, h in previous["sources"].items())
    return {
        "scope": "Natural proposals using the same candidate for both arms. Host configuration diagnostic only. No automatic document content or user prompt changes. No ranking.",
        "package": package,
        "order": {k: list(v) for k, v in base.ORDERS.items()},
        "fixtures": fixtures,
        "metadata": catalog("duration"),
        "config": base.sha(CONTROL),
        "trial": base.sha(TRIAL),
        "settings": base.sha(Path("settings.json")),
        "sources": {
            **previous["sources"],
            **{
                n: base.sha(base.ROOT / n)
                for n in ("contract_index.py", "contract_verification.py")
            },
        },
        "model": base.driver.MODEL,
        "effort": "medium",
        "limits": list(base.driver.LIMITS),
        "per_case_usd": base.driver.CAP,
        "seconds": 90,
        "wall": base.LIMIT,
        "criteria": "Two sessions per task per arm. Require 4/4 verified repairs including isolated mutants and grids, at least two more verified than default, no per-task regression. Record document arrival before editing. No retries.",
    }


def run(case):
    plan = register()
    assert base.read(base.PLAN) == plan
    settings = base.read(Path("settings.json"))
    tools = {k: Path(v) for k, v in settings["tools"].items()}
    tools["orch"] = Path("orch").resolve()
    base.driver.Trace = Trace
    key = base.provider_key()
    start = time.monotonic()
    for i, arm in enumerate(base.ORDERS[case]):
        assert time.monotonic() - start <= base.LIMIT - 90
        base.driver.CONFIG = TRIAL if arm == "trial" else CONTROL
        folder = Path("live") / case / f"{i}-{arm}"
        base.driver.run(folder, tools, settings["connect_port"], case, "orch", key)
        rows = base.read_lines(folder / "meter/turn-1.jsonl")
        if not rows or any(
            r.get("rejected") or r.get("disconnected") or r.get("estimated_usd") is None
            for r in rows
        ):
            raise ValueError("incomplete meter")
        if any(r["progress"]["guidance"] != (arm == "trial") for r in rows):
            raise ValueError("unexpected metadata")


def main():
    if not __debug__:
        raise RuntimeError("enable assertions")
    os.umask(0o077)
    create = sys.argv[1:] == ["--register"]
    plan = register(create)
    if create:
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
            list(workers.map(run, base.ORDERS))
    elif sys.argv[1] == "--audit":
        result = contract_verification.audit(plan)
        for case, group in result["groups"].items():
            for name, row in group["rows"].items():
                meter = base.read_lines(
                    Path("live") / case / name / "meter/turn-1.jsonl"
                )
                edits = [
                    r["index"]
                    for r in meter
                    if set(r["calls"]) & {"file_edit", "file_write", "apply_patch"}
                ]
                row["first_dedicated_edit"] = min(edits, default=None)
        base.save(Path("report.json"), result)
    else:
        raise ValueError("unknown operation")


if __name__ == "__main__":
    main()
