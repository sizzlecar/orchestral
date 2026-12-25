"""Opt-in macOS release check. Pin both unpacked binaries and use the original client paths."""

import json
import os
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import boundary_repairs
import boundary_sweep
import contract_batch as b
from contract_batch import driver

ORDER = {
    "duration": ["pi", "trial", "opencode", "prior"],
    "sensors": ["prior", "opencode", "trial", "pi"],
}
BASE = driver.fixture
GRID = """
import itertools, statistics, app, logic
counts = dict(total=0,public=0,helper=0)
for n in range(6):
    for raw in itertools.product([None,-2,-1,0,1,9],repeat=n):
        counts["total"] += 1
        good = [x for x in raw if x is not None]
        expected = statistics.median_low(good) if good else None
        for label,fn,values in (("public",app.display,raw),("helper",logic.middle,good)):
            arg = list(values)
            result = fn(arg)
            counts[label] += type(result) is type(expected) and result==expected and arg==list(values)
print(json.dumps(counts))
"""


def fixture(case, logic=False, wiring=False):
    files = BASE(case, logic, wiring)
    if case == "sensors":
        files["API.md"] = files["README.md"]
        files["README.md"] = (
            "Sensor summary library. Run tests with python3 -B -m unittest -v.\n"
        )
    return files


def setup():
    driver.fixture = b.review.fixture = fixture
    original = boundary_repairs.setup()["duration"]
    key = "sensors"

    def vector(*raw):
        clean = sorted(x for x in raw if x is not None)
        return [
            [list(raw)],
            [[x for x in raw if x is not None]],
            clean[(len(clean) - 1) // 2] if clean else None,
        ]

    simple = vector(7, 3, 1)
    broken = vector(0, 6, None, 1, 5)
    obj = b.Project(
        "传感器报表里中间读数不对，尤其是混有缺测值的时候。请修好。",
        "",
        """def middle(values):
    return sorted(values)[len(values) // 2] if values else None

def display(samples):
    return middle([v for v in samples if v])""",
        "display",
        "middle",
        {
            n: {"display": a, "middle": h}
            for n, (a, h, _) in [("ordinary", simple), ("affected", broken)]
        },
        "affected",
        simple[2],
        broken[2],
        ("len(values) // 2", "(len(values) - 1) // 2"),
        ("if v]", "if v is not None]"),
    )
    driver.CASES[key] = obj
    driver.CONTRACT[key] = (
        "display accepts a list of integer readings and missing readings (None). Discard only None. middle accepts a list of integers. Both return the lower median (the smaller middle value for even counts), or None if empty. Do not mutate inputs."
    )
    driver.EXTRA[key] = [
        vector(),
        vector(None),
        vector(0),
        vector(2, 8),
        vector(9, 1, 0),
        vector(-5, None, 0, 2),
        vector(4, 4, 1, 1),
    ]
    return {
        "duration": original,
        key: {
            "input": driver.qualify(key),
            "vectors": len(driver.vectors(key)),
            "prompt": b.digest(driver.prompt(obj)),
        },
    }


def grid(case, files):
    if case == "duration":
        return boundary_sweep.sweep(case, files)
    result = driver.isolated(files, GRID)
    assert result["total"] == 9331
    return result


class Trace(driver.Trace):
    def relay(self, row):
        self.server.milestones = self
        return super().relay(row)

    def observe(self, body):
        case = self.server.evidence.parents[2].name
        system = str([m for m in body["input"] if m.get("role") == "system"])
        marker = driver.CONTRACT[case]
        return {
            "index": "project_documentation" in system,
            "in_system": marker in system,
            "document": any(
                marker in str(m)
                for m in body["input"]
                if m.get("type") == "function_call_output"
            ),
        }


def register():
    fixtures = setup()
    reports = b.ROOT.parent / "reports"
    parent = b.read(reports / "2026-12-26-contract-boundaries.json")["plan"]
    settings = b.read(Path("settings.json"))
    assert fixtures["duration"] == parent["fixtures"]["duration"]
    assert (
        b.sha(driver.CONFIG) == parent["config"]
        and b.sha(Path("settings.json")) == parent["settings"]
    )
    assert driver.MODEL == settings["model"] == parent["model"]
    sources = {**parent["sources"], Path(__file__).name: b.sha(Path(__file__))}
    assert all(b.sha(b.ROOT / k) == v for k, v in sources.items())
    packages = {
        k: b.read(reports / f"2026-12-26-candidate-{suffix}.json")["package"]
        for k, suffix in [("prior", "page-recovery"), ("trial", "discovery")]
    }
    files = {
        arm: Path(arm).resolve() if arm in packages else Path(settings["tools"][arm])
        for arm in ORDER["duration"]
    }
    for arm, path in files.items():
        expected = (
            packages[arm]["executable_sha256"]
            if arm in packages
            else settings["identities"][arm]["sha256"]
        )
        assert b.sha(path) == expected
    return (
        {
            "order": ORDER,
            "packages": packages,
            "clients": {k: b.sha(v) for k, v in files.items()},
            "sources": sources,
            "fixtures": fixtures,
            **{
                k: parent[k]
                for k in (
                    "config",
                    "model",
                    "effort",
                    "settings",
                    "seconds",
                    "limits",
                    "per_case_usd",
                    "wall",
                )
            },
            "criteria": "Representative only, one attempt each. Require both independent grids, both mutants, suite, unchanged docs and scope, verified final command and delivery. No replacements. No stage credit.",
        },
        files,
        settings,
    )


def controls():
    for case in ORDER:
        for logic, wiring in [
            (False, False),
            (False, True),
            (True, False),
            (True, True),
        ]:
            g = grid(case, fixture(case, logic, wiring))
            assert (g["helper"] == g["total"]) == logic
            assert (g["public"] == g["total"]) == (logic and wiring)


def client(arm):
    return "orch" if arm in ("prior", "trial") else arm


def run(case):
    plan, files, settings = register()
    assert b.read(b.PLAN) == plan
    tools = {k: Path(v) for k, v in settings["tools"].items()}
    driver.Trace = Trace
    key = b.provider_key()
    start = time.monotonic()
    for arm in ORDER[case]:
        assert time.monotonic() - start <= b.LIMIT - 90
        folder = Path("live") / case / arm
        peer = client(arm)
        driver.run(
            folder,
            {**tools, peer: files[arm]},
            settings["connect_port"],
            case,
            peer,
            key,
        )
        raw = b.read_lines(folder / "meter/turn-1.jsonl")
        if not raw or any(
            r.get("rejected") or r.get("disconnected") or r.get("estimated_usd") is None
            for r in raw
        ):
            raise ValueError("incomplete meter")


def audit(plan):
    groups = {}
    seen = set()
    for case, order in ORDER.items():
        root = Path("live") / case
        rows = {}
        calls = []
        assert {p.name for p in root.iterdir()} == set(order) | {"ledger.jsonl"}
        for arm in order:
            folder = root / arm
            row, raw = b.review.review(folder, case, client(arm), seen)
            assert all(
                not r["progress"]["in_system"]
                and r["progress"]["index"] == (arm == "trial")
                for r in raw
            )
            row["docs_input"] = [r["index"] for r in raw if r["progress"]["document"]]
            row["answer"] = b.digest(
                b.final_text(client(arm), (folder / "turn-1/stdout.txt").read_text())
            )
            row["ms_by_request"] = [r["ms"] for r in raw]
            initial = b.read(folder / "initial.json")
            for n in set(initial) - set(driver.FILES):
                row["scope"] &= all(
                    t.get(n) == initial[n]
                    for t in [r["workspace"] for r in raw]
                    + [b.read(folder / "final.json")]
                )
            g = grid(case, {n: (folder / n).read_text() for n in driver.FILES})
            row["grid"] = g
            row["verified"] = (
                all(
                    row[k]
                    for k in (
                        "public",
                        "helper",
                        "suite",
                        "scope",
                        "delivered",
                        "verified_round",
                        "detect_logic",
                        "detect_wiring",
                    )
                )
                and g["public"] == g["helper"] == g["total"]
            )
            rows[arm] = row
            calls.extend(raw)
        groups[case] = {
            "rows": rows,
            "requests": len(calls),
            "usd": b.ledger_check(
                b.read_lines(root / "ledger.jsonl"), calls, driver.CAP
            ),
        }
    return {"plan": plan, "registration": b.sha(b.PLAN), "groups": groups}


def main():
    if not __debug__:
        raise RuntimeError("enable assertions")
    os.umask(0o077)
    plan, _files, settings = register()
    assert (b.LIMIT, driver.CAP, list(driver.LIMITS)) == (
        plan["wall"],
        plan["per_case_usd"],
        plan["limits"],
    )
    controls()
    if sys.argv[1:] == ["--register"]:
        with b.PLAN.open("x") as f:
            json.dump(plan, f, indent=2)
        print(b.sha(b.PLAN))
        return
    assert (
        len(sys.argv) == 3 and b.sha(b.PLAN) == sys.argv[2] and plan == b.read(b.PLAN)
    )
    if sys.argv[1] == "--live":
        b.check_upstream(settings["connect_port"])
        Path("live").mkdir()
        with ProcessPoolExecutor(max_workers=2) as pool:
            list(pool.map(run, ORDER))
    elif sys.argv[1] == "--audit":
        b.save(Path("report.json"), audit(plan))
    else:
        raise ValueError("invalid operation")


if __name__ == "__main__":
    main()
