"""Controlled first batch on public tasks, followed by a native metered repair."""

import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import contract_batch as batch
from contract_sweep import sweep
from edit_capture import Capture

CASES = {"duration": ("0-old", (240, 300, 320)), "tags": ("1-old", (240, 260, 300))}
ORDERS = {
    "duration": ("source", "docs", "docs", "source"),
    "tags": ("docs", "source", "source", "docs"),
}
driver = batch.driver


def reads(case, arm):
    files = driver.fixture(case)
    series = []
    for name, end in zip(driver.FILES, CASES[case][1], strict=True):
        series.append(
            (
                "exec_command",
                {"cmd": f"sed -n '1,{end}p' {name}"},
                {"exit_code": 0, "stderr": "", "stdout": files[name]},
            )
        )
    if arm == "docs":
        series.append(("file_read", {"path": "README.md"}, files["README.md"]))
    elif arm != "source":
        raise ValueError(arm)
    return series


class Replay(batch.Observation):
    def do_POST(self):
        server = self.server
        if not hasattr(server, "script"):
            case = server.evidence.parents[2].name
            arm = server.evidence.parents[1].name.split("-")[1]
            server.script = [[(k, json.dumps(args)) for k, args, _ in reads(case, arm)]]
            server.seen = []
            return Capture.do_POST(self)
        return super().do_POST()

    def observe(self, body):
        progress = super().observe(body)
        if len(self.server.rows) == 1:
            case = self.server.evidence.parents[2].name
            outputs = [
                x for x in body["input"] if x.get("type") == "function_call_output"
            ]
            progress["source_contents"] = [
                f
                for f in driver.FILES
                if any(
                    driver.fixture(case)[f] in str(x.get("output", ""))
                    or json.dumps(driver.fixture(case)[f])[1:-1]
                    in str(x.get("output", ""))
                    for x in outputs
                )
            ]
            progress["output_ids"] = [x["call_id"] for x in outputs]
        return progress


def registration():
    plan, tools, port = batch.register()
    plan["fixtures"] = {"duration": plan["fixtures"]["duration"], "tags": batch.tags()}
    report = batch.read(batch.ROOT.parent / "reports/2026-12-26-contract-batch.json")
    for case, (name, _) in CASES.items():
        p = Path("../live") / case / name
        ref = report["groups"][case]["rows"][name]
        if (
            ref["repair"]
            or ref["docs_input"]
            or batch.sha(p / "meter/turn-1.jsonl") != ref["journal"]
            or plan["fixtures"][case] != report["plan"]["fixtures"][case]
        ):
            raise ValueError("source drift")
        actions = batch.load(p, "orch", 1)
        if [
            (a.tool, a.args, a.result) for a in actions if a.start == actions[0].start
        ] != reads(case, "source"):
            raise ValueError("first batch differs")
    plan["clients"] = {"orch": plan["clients"]["orch"]}
    plan["order"] = {k: list(v) for k, v in ORDERS.items()}
    plan["sources"].update(
        {
            n: batch.sha(batch.ROOT / n)
            for n in (
                "contract_context.py",
                "contract_batch.py",
                "contract_sweep.py",
                "boundary_sweep.py",
                "edit_capture.py",
                "peer_replay.py",
                "score.py",
                "response_rounds.py",
                "native_evidence.py",
            )
        }
    )
    plan["criteria"] = (
        "Diagnostic only. Native candidate, scripted local read batch from the failed run, plus an actual guarded document read in docs. No access to hidden cases. Require all four docs repairs, both isolated defect detections, scope, final command and delivery, both interfaces on original vectors and supplemental grids. Require >=2 more complete repairs than source and no task regression. No replacements, no ranking."
    )
    return plan, tools, port


def run(case, tools, port, key):
    start = time.monotonic()
    for i, arm in enumerate(ORDERS[case]):
        if time.monotonic() - start > batch.LIMIT - 90:
            raise TimeoutError(case)
        path = Path("live") / case / f"{i}-{arm}"
        driver.run(path, tools, port, case, "orch", key)
        if any(
            r.get("rejected") or r.get("disconnected") or r.get("estimated_usd") is None
            for r in batch.read_lines(path / "meter/turn-1.jsonl")
        ):
            raise ValueError("meter")


def audit(plan):
    groups = {}
    seen = set()
    for case, order in ORDERS.items():
        root = Path("live") / case
        rows = {}
        calls = []
        for i, arm in enumerate(order):
            folder = root / f"{i}-{arm}"
            script = reads(case, arm)
            r, raw = batch.review.review(
                folder, case, "orch", seen, scripted_reads=script
            )
            first = raw[0]["progress"]
            if (
                first["entry"] != [case]
                or first["docs"] != ([case] if arm == "docs" else [])
                or first["output_ids"] != [f"call_0_{v}" for v in range(len(script))]
                or first["source_contents"] != list(driver.FILES)
            ):
                raise ValueError(("incorrect model history", first))
            r["first"] = first
            r["docs_input"] = [v["index"] for v in raw if case in v["progress"]["docs"]]
            r["answer"] = batch.digest(
                batch.final_text("orch", (folder / "turn-1/stdout.txt").read_text())
            )
            grid = sweep(case, {n: (folder / n).read_text() for n in driver.FILES})
            r["grid"] = grid
            r["verified"] = (
                all(
                    r[z]
                    for z in (
                        "public",
                        "helper",
                        "suite",
                        "detect_logic",
                        "detect_wiring",
                        "scope",
                        "verified_round",
                        "delivered",
                    )
                )
                and grid["public"] == grid["helper"] == grid["total"]
            )
            calls.extend(raw)
            rows[folder.name] = r
        if {p.name for p in root.iterdir()} != set(rows) | {"ledger.jsonl"}:
            raise ValueError("inventory")
        groups[case] = {
            "requests": len(calls),
            "rows": rows,
            "usd": batch.ledger_check(
                batch.read_lines(root / "ledger.jsonl"), calls, driver.CAP
            ),
        }
    return {"plan": plan, "registration": batch.sha(batch.PLAN), "groups": groups}


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    os.umask(0o077)
    plan, tools, port = registration()
    if sys.argv[1:] == ["--register"]:
        with batch.PLAN.open("x") as f:
            json.dump(plan, f, indent=2)
        print(batch.sha(batch.PLAN))
    elif (
        len(sys.argv) >= 3
        and batch.read(batch.PLAN) == plan
        and batch.sha(batch.PLAN) == sys.argv[2]
    ):
        if sys.argv[1] == "--live" and len(sys.argv) == 3:
            driver.Trace = Replay
            batch.check_upstream(port)
            key = batch.provider_key()
            Path("live").mkdir()
            with ThreadPoolExecutor(max_workers=2) as pool:
                jobs = [pool.submit(run, c, tools, port, key) for c in ORDERS]
                for job in jobs:
                    job.result()
        elif sys.argv[1] == "--audit" and len(sys.argv) == 4:
            batch.save(Path(sys.argv[3]), audit(plan))
        else:
            raise ValueError("operation")
    else:
        raise ValueError("register or verify the pinned plan")
