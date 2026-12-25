"""Single fresh public cross-module transfer task. No change to the formal panels."""

import json
import os
import sys
import time
from pathlib import Path

from contract_host import ENABLED, base
from meter import user_text

CASE = "alerts"
ORDER = ("pi", "orch", "opencode", "configured")
driver = base.driver
DOC = "Only active and acknowledged alerts count. Resolved and suppressed alerts do not count. Input order is arbitrary. For each service return the largest integer priority among counted alerts. Priorities may be negative. peak receives already filtered (service,priority) pairs. Both functions return a dict. Do not mutate input."


def setup():
    def vector(*events):
        rows = [{"service": k, "priority": p, "state": s} for k, p, s in events]
        pairs = [(k, p) for k, p, s in events if s in {"active", "acknowledged"}]
        result = {k: max(n for name, n in pairs if name == k) for k, _ in pairs}
        return [[rows], [pairs], result]

    plain = vector(("one", 4, "active"))
    problem = vector(
        ("one", 7, "active"), ("one", 2, "active"), ("two", 9, "suppressed")
    )
    driver.CASES[CASE] = base.Project(
        "告警汇总里出现了本该排除的服务，而且同一服务的最高优先级有时算错。请修复。",
        "",
        """def peak(pairs):
    out = {}
    for service, priority in pairs:
        out[service] = priority
    return out

def summarize(alerts):
    return peak([(a["service"], a["priority"]) for a in alerts if a["state"] != "resolved"])""",
        "summarize",
        "peak",
        {
            k: {"summarize": a, "peak": b}
            for k, (a, b, _) in [("ordinary", plain), ("affected", problem)]
        },
        "affected",
        plain[2],
        problem[2],
        (
            "out[service] = priority",
            "out[service] = max(priority, out.get(service,priority))",
        ),
        ('a["state"] != "resolved"', 'a["state"] in {"active","acknowledged"}'),
    )
    driver.CONTRACT[CASE] = DOC
    driver.EXTRA[CASE] = [
        vector(),
        vector(("a", 5, "suppressed")),
        vector(("a", 1, "acknowledged")),
        vector(("z", -2, "active"), ("z", -9, "active")),
        vector(("x", 9, "resolved"), ("x", 4, "acknowledged")),
        vector(("a", 4, "active"), ("b", 6, "active"), ("a", 2, "acknowledged")),
        vector(("b", 0, "active"), ("b", 12, "suppressed")),
    ]
    return driver.qualify(CASE)


GRID = """
import app,logic,itertools,copy
events=list(itertools.product("ab",(-3,0,4),("active","acknowledged","suppressed","resolved")))
counts=dict(total=0,public=0,helper=0)
for n in range(4):
    for group in itertools.product(events,repeat=n):
        counts["total"]+=1
        rows=[dict(service=k,priority=p,state=s) for k,p,s in group]
        pairs=[(k,p) for k,p,s in group if s in ("active","acknowledged")]
        expected=dict(sorted(pairs,key=lambda item:item[1]))
        for name,f,src in (("public",app.summarize,rows),("helper",logic.peak,pairs)):
            arg=copy.deepcopy(src)
            value=f(arg)
            counts[name]+=arg==src and type(value) is dict and value==expected and all(type(p) is int for p in value.values())
print(json.dumps(counts))
"""


def register():
    plan, tools, port = base.register()
    proof = base.read(Path("verified.json"))
    tools["orch"] = Path("current").resolve()
    if (
        base.sha(tools["orch"]) != proof["executable_sha256"]
        or proof["revision"] != "02ef72419130c954a3b5ae278b8f25a4db7a6d19"
    ):
        raise ValueError("candidate changed")
    plan["candidate"] = proof["revision"]
    plan["clients"]["orch"] = proof["executable_sha256"]
    plan["enabled"] = base.sha(ENABLED)
    if ENABLED.read_text() != Path("base.yaml").read_text().replace(
        "agent:\n", 'agent:\n  project_references: ["README.md"]\n', 1
    ):
        raise ValueError("configuration drift")
    plan["order"] = list(ORDER)
    plan["fixtures"] = {CASE: setup()}
    for logic, wiring in ((False, False), (False, True), (True, False), (True, True)):
        g = driver.isolated(driver.fixture(CASE, logic, wiring), GRID)
        if (
            g["total"] != 14425
            or (g["public"] == 14425) != (logic and wiring)
            or (g["helper"] == 14425) != logic
        ):
            raise ValueError("bad control")
    plan["sources"].update(
        {
            n: base.sha(base.ROOT / n)
            for n in (
                "contract_transfer.py",
                "contract_host.py",
                "contract_batch.py",
                "native_evidence.py",
                "response_rounds.py",
                "score.py",
            )
        }
    )
    plan["criteria"] = (
        "One attempt per arm. Require scope, verified final test command, delivery, suite and both APIs passing vectors and 14425 grid items without mutation. Report detection of isolated defects separately. Configured run gets a Host-selected document and is excluded from the default three-client comparison. No ranking."
    )
    return plan, tools, port


def peer(arm):
    return "orch" if arm == "configured" else arm


class Evidence(driver.Trace):
    def relay(self, row):
        self.server.milestones = self
        return super().relay(row)

    def observe(self, body):
        return {
            "reference": any(
                DOC in text and "project_references" in text for text in user_text(body)
            )
        }


def audit(plan):
    rows = {}
    seen = set()
    calls = []
    for arm in ORDER:
        p = Path("live") / arm
        r, raw = base.review.review(p, CASE, peer(arm), seen)
        if any(c["progress"]["reference"] != (arm == "configured") for c in raw):
            raise ValueError("misattributed context")
        r["answer"] = base.digest(
            base.final_text(peer(arm), (p / "turn-1/stdout.txt").read_text())
        )
        g = driver.isolated({n: (p / n).read_text() for n in driver.FILES}, GRID)
        r["grid"] = g
        r["verified"] = (
            all(
                r[k]
                for k in (
                    "scope",
                    "verified_round",
                    "delivered",
                    "suite",
                    "public",
                    "helper",
                )
            )
            and g["public"] == g["helper"] == g["total"] == 14425
        )
        rows[arm] = r
        calls.extend(raw)
    return {
        "plan": plan,
        "registration": base.sha(base.PLAN),
        "rows": rows,
        "requests": len(calls),
        "usd": base.ledger_check(
            base.read_lines(Path("live/ledger.jsonl")), calls, driver.CAP
        ),
    }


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
            driver.Trace = Evidence
            base.check_upstream(port)
            key = base.provider_key()
            Path("live").mkdir()
            start = time.monotonic()
            for arm in ORDER:
                if time.monotonic() - start > base.LIMIT - 90:
                    raise TimeoutError(arm)
                if arm == "configured":
                    driver.CONFIG = ENABLED
                driver.run(Path("live") / arm, tools, port, CASE, peer(arm), key)
        elif sys.argv[1] == "--audit" and len(sys.argv) == 4:
            base.save(Path(sys.argv[3]), audit(plan))
        else:
            raise ValueError("operation")
    else:
        raise ValueError("register or verify the pinned plan")
