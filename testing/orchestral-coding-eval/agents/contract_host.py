"""Native diagnostic of optional Host references. Never script model decisions."""

import json
import os
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import contract_batch as base
import yaml
from contract_sweep import sweep
from meter import user_text

BINARY = Path("trial-orch").resolve()
ENABLED = Path("enabled.yaml").resolve()
ORDER = {"duration": ["off", "on", "on", "off"], "tags": ["on", "off", "off", "on"]}


class Evidence(base.Observation):
    def observe(self, body):
        case = self.server.evidence.parents[2].name
        content = base.driver.fixture(case)["README.md"]
        expected = {"project_references": [{"source": "README.md", "content": content}]}
        users = list(user_text(body))
        refs = [json.loads(u) for u in users if u.startswith('{"project_references":')]
        return {
            "reference": refs == [expected],
            "count": len(refs),
            "system_leak": any(
                base.MARKERS[case] in str(m)
                for m in body["input"]
                if m.get("role") == "system"
            ),
            "doc_in_tool": case in super().observe(body)["docs"],
        }


def register():
    plan, tools, port = base.register()
    plan["fixtures"] = {"duration": plan["fixtures"]["duration"], "tags": base.tags()}
    control = yaml.safe_load(Path("base.yaml").read_text())
    assert not control["agent"].get("project_references")
    control["agent"]["project_references"] = ["README.md"]
    if yaml.safe_load(ENABLED.read_text()) != control:
        raise ValueError("configuration drift")
    plan["candidate"] = Path("revision").read_text().strip()
    plan["clients"] = {"orch": base.sha(BINARY)}
    plan["enabled"] = base.sha(ENABLED)
    plan["order"] = ORDER
    plan["sources"].update(
        {
            n: base.sha(base.ROOT / n)
            for n in (
                "contract_batch.py",
                "contract_host.py",
                "contract_sweep.py",
                "boundary_sweep.py",
                "native_evidence.py",
                "response_rounds.py",
                "score.py",
            )
        }
    )
    plan["criteria"] = (
        "Natural native development runs. No replacement. On must pass all four repairs, detect each isolated defect, deliver in scope with final verification, pass grids and improve by >=2 over off with no task regression. Verify one complete reference in each user projection when enabled and none when disabled. No system text disclosure. No ranking."
    )
    return plan, dict(tools, orch=BINARY), port


def run(case):
    plan, tools, port = register()
    if plan != base.read(base.PLAN):
        raise ValueError("resource changed")
    key = base.provider_key()
    start = time.monotonic()
    base.driver.Trace = Evidence
    for i, arm in enumerate(ORDER[case]):
        if time.monotonic() - start > base.LIMIT - 90:
            raise TimeoutError(case)
        base.driver.CONFIG = ENABLED if arm == "on" else Path("base.yaml").resolve()
        folder = Path("live") / case / f"{i}-{arm}"
        base.driver.run(folder, tools, port, case, "orch", key)
        if any(
            r.get("rejected") or r.get("disconnected") or r.get("estimated_usd") is None
            for r in base.read_lines(folder / "meter/turn-1.jsonl")
        ):
            raise ValueError("incomplete meter")


def audit(plan):
    groups = {}
    seen = set()
    for case, order in ORDER.items():
        root = Path("live") / case
        rows = {}
        calls = []
        for i, arm in enumerate(order):
            folder = root / f"{i}-{arm}"
            row, raw = base.review.review(folder, case, "orch", seen)
            progress = [r["progress"] for r in raw]
            if any(
                o["system_leak"]
                or o["reference"] != (arm == "on")
                or o["count"] != int(arm == "on")
                for o in progress
            ):
                raise ValueError("unexpected projection")
            row["reference_requests"] = sum(o["reference"] for o in progress)
            row["docs_via_tools"] = any(o["doc_in_tool"] for o in progress)
            row["answer"] = base.digest(
                base.final_text("orch", (folder / "turn-1/stdout.txt").read_text())
            )
            g = sweep(case, {n: (folder / n).read_text() for n in base.driver.FILES})
            row["grid"] = g
            row["verified"] = (
                all(
                    row[k]
                    for k in (
                        "public",
                        "helper",
                        "scope",
                        "delivered",
                        "suite",
                        "detect_logic",
                        "detect_wiring",
                        "verified_round",
                    )
                )
                and g["public"] == g["helper"] == g["total"]
            )
            rows[folder.name] = row
            calls.extend(raw)
        if {p.name for p in root.iterdir()} != set(rows) | {"ledger.jsonl"}:
            raise ValueError("inventory")
        groups[case] = {
            "rows": rows,
            "requests": len(calls),
            "usd": base.ledger_check(
                base.read_lines(root / "ledger.jsonl"), calls, base.driver.CAP
            ),
        }
    return {"registration": base.sha(base.PLAN), "plan": plan, "groups": groups}


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    os.umask(0o077)
    plan, tools, port = register()
    if sys.argv[1:] == ["--register"]:
        with base.PLAN.open("x") as f:
            json.dump(plan, f, indent=2)
        print(base.sha(base.PLAN))
    elif (
        len(sys.argv) >= 3
        and base.read(base.PLAN) == plan
        and base.sha(base.PLAN) == sys.argv[2]
    ):
        if sys.argv[1] == "--live" and len(sys.argv) == 3:
            base.check_upstream(port)
            Path("live").mkdir()
            with ProcessPoolExecutor(max_workers=2) as pool:
                list(pool.map(run, ORDER))
        elif sys.argv[1] == "--audit" and len(sys.argv) == 4:
            base.save(Path(sys.argv[3]), audit(plan))
        else:
            raise ValueError("operation")
    else:
        raise ValueError("register or verify the pinned plan")
