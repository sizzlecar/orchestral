"""New cross-module shipping diagnostic. No staged evaluation credit."""

import json
import os
import sys
import time
from pathlib import Path

import contract_batch as b
from contract_batch import driver

CASE = "shipment"
ORDER = ("prior", "pi", "trial", "opencode")
DOC = "orders is a list of dicts. Count only ready and packed orders. Ignore cancelled and pending orders. Each order ships separately. cartons accepts already filtered nonnegative integer quantities. Each carton holds up to eight units. Return an integer. Zero units use no cartons. Do not mutate inputs."


def setup():
    def vector(*items):
        orders = [{"state": s, "units": n} for s, n in items]
        values = [n for s, n in items if s in ("ready", "packed")]
        return [[orders], [values], sum((n + 7) // 8 for n in values)]

    simple = vector(("ready", 8))
    broken = vector(("ready", 1), ("packed", 9), ("cancelled", 16), ("pending", 8))
    driver.CASES[CASE] = b.Project(
        "发货单的纸箱总数算错了，取消的订单也被算进去了。请修复。",
        "",
        """def cartons(quantities):
    return sum(n // 8 for n in quantities)

def estimate(orders):
    return cartons([o["units"] for o in orders])""",
        "estimate",
        "cartons",
        {
            name: {"estimate": a, "cartons": c}
            for name, (a, c, _) in [("ordinary", simple), ("affected", broken)]
        },
        "affected",
        simple[2],
        broken[2],
        ("n // 8", "(n + 7) // 8"),
        ("for o in orders]", 'for o in orders if o["state"] in ("ready", "packed")]'),
    )
    driver.CONTRACT[CASE] = DOC
    driver.EXTRA[CASE] = [
        vector(),
        vector(("packed", 0)),
        vector(("packed", 8)),
        vector(("pending", 8)),
        vector(("cancelled", 8)),
        vector(("ready", 1), ("ready", 1)),
        vector(("ready", 17), ("packed", 15)),
    ]
    return driver.qualify(CASE)


GRID = """
import app,logic,itertools,copy
counts=dict(public=0,helper=0,total=0)
events=list(itertools.product(("ready","packed","pending","cancelled"),(0,1,7,8,9,16)))
for length in range(4):
    for seq in itertools.product(events,repeat=length):
        counts["total"]+=1
        records=[dict(state=s,units=n) for s,n in seq]
        values=[n for s,n in seq if s not in {"pending","cancelled"}]
        expected=sum(len(range(0,n,8)) for n in values)
        for key,f,items in (("public",app.estimate,records),("helper",logic.cartons,values)):
            arg=copy.deepcopy(items)
            value=f(arg)
            counts[key]+=type(value) is int and value==expected and arg==items
print(json.dumps(counts))
"""


class Trace(driver.Trace):
    def relay(self, row):
        self.server.milestones = self
        return super().relay(row)

    def observe(self, body):
        system = str([m for m in body["input"] if m.get("role") == "system"])
        return {
            "index": "project_documentation" in system,
            "body_in_system": DOC in system,
            "document": any(
                DOC in str(m)
                for m in body["input"]
                if m.get("type") == "function_call_output"
            ),
        }


def register():
    settings = b.read(Path("settings.json"))
    tools = {k: Path(v) for k, v in settings["tools"].items()}
    files = {
        arm: Path(arm).resolve() if arm in ("prior", "trial") else tools[arm]
        for arm in ORDER
    }
    clients = {k: b.sha(v) for k, v in files.items()}
    prior = b.read(b.ROOT.parent / "reports/2026-12-26-candidate-page-recovery.json")[
        "package"
    ]
    assert clients["prior"] == prior["executable_sha256"]
    assert all(
        clients[k] == settings["identities"][k]["sha256"] for k in ("pi", "opencode")
    )
    parent = Path("../contracts/plan.json")
    unchanged = b.read(parent)
    assert clients["trial"] == unchanged["clients"]["trial"]
    assert (
        b.sha(driver.CONFIG) == unchanged["config"]
        and b.sha(Path("settings.json")) == unchanged["settings"]
    )
    assert settings["model"] == driver.MODEL
    assert all(b.sha(b.ROOT / k) == v for k, v in unchanged["sources"].items())
    fixture = setup()
    for logic, wiring in [(False, False), (True, False), (False, True), (True, True)]:
        g = driver.isolated(driver.fixture(CASE, logic, wiring), GRID)
        assert (
            g["total"] == 14425
            and (g["public"] == 14425) == (logic and wiring)
            and (g["helper"] == 14425) == logic
        )
    plan = {
        "order": list(ORDER),
        "clients": clients,
        "config": unchanged["config"],
        "prior": prior["revision"],
        "parent": b.sha(parent),
        "sources": {**unchanged["sources"], Path(__file__).name: b.sha(Path(__file__))},
        "model": driver.MODEL,
        "effort": "medium",
        "fixture": fixture,
        "prompt": b.digest(driver.prompt(driver.CASES[CASE])),
        "limits": list(driver.LIMITS),
        "seconds_per_client": 90,
        "wall_seconds": b.LIMIT,
        "cap_usd": driver.CAP,
        "criteria": "One new transfer attempt per client. Default config. Require both interfaces and 14425 grid checks, both mutants detected by added regression, scope, delivery, suite and final verified command. No replacements or stage credit.",
    }
    return plan, files, tools, settings["connect_port"]


def audit(plan):
    rows = {}
    seen = set()
    calls = []
    assert {p.name for p in Path("live").iterdir()} == set(ORDER) | {"ledger.jsonl"}
    for arm in ORDER:
        client = "orch" if arm in ("prior", "trial") else arm
        folder = Path("live") / arm
        row, raw = b.review.review(folder, CASE, client, seen)
        assert all(
            not r["progress"]["body_in_system"]
            and r["progress"]["index"] == (arm == "trial")
            for r in raw
        )
        row["docs_input"] = [r["index"] for r in raw if r["progress"]["document"]]
        row["answer"] = b.digest(
            b.final_text(client, (folder / "turn-1/stdout.txt").read_text())
        )
        grid = driver.isolated(
            {n: (folder / n).read_text() for n in driver.FILES}, GRID
        )
        row["grid"] = grid
        row["verified"] = (
            all(
                row[k]
                for k in (
                    "public",
                    "helper",
                    "scope",
                    "suite",
                    "delivered",
                    "verified_round",
                    "detect_logic",
                    "detect_wiring",
                )
            )
            and grid["helper"] == grid["public"] == grid["total"] == 14425
        )
        rows[arm] = row
        calls.extend(raw)
    return {
        "registration": b.sha(b.PLAN),
        "plan": plan,
        "rows": rows,
        "requests": len(calls),
        "usd": b.ledger_check(
            b.read_lines(Path("live/ledger.jsonl")), calls, driver.CAP
        ),
    }


def main():
    if not __debug__:
        raise RuntimeError("enable assertions")
    os.umask(0o077)
    plan, files, tools, port = register()
    if sys.argv[1:] == ["--register"]:
        with b.PLAN.open("x") as f:
            json.dump(plan, f, indent=2)
        print(b.sha(b.PLAN))
        return
    assert (
        len(sys.argv) == 3 and b.sha(b.PLAN) == sys.argv[2] and plan == b.read(b.PLAN)
    )
    if sys.argv[1] == "--live":
        driver.Trace = Trace
        b.check_upstream(port)
        key = b.provider_key()
        Path("live").mkdir()
        start = time.monotonic()
        for arm in ORDER:
            if time.monotonic() - start > b.LIMIT - 90:
                raise TimeoutError(arm)
            client = "orch" if arm in ("prior", "trial") else arm
            folder = Path("live") / arm
            driver.run(folder, {**tools, client: files[arm]}, port, CASE, client, key)
            meter = b.read_lines(folder / "meter/turn-1.jsonl")
            if not meter or any(
                r.get("rejected")
                or r.get("disconnected")
                or r.get("estimated_usd") is None
                for r in meter
            ):
                raise ValueError("incomplete meter")
    elif sys.argv[1] == "--audit":
        b.save(Path("report.json"), audit(plan))
    else:
        raise ValueError("invalid operation")


if __name__ == "__main__":
    main()
