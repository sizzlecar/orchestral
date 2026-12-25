"""Public D15/D16 derivatives for an opt-in, metered, single-turn repair probe."""

import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import interface_repairs as driver
import interface_review as review
from exercise_receipts import read
from exercises import save, sha
from interface_cases import Project
from meter import check_upstream, digest
from native import provider_key
from native_evidence import final_text, ledger_check
from score import read_lines

ROOT = Path(__file__).resolve().parent
FIXTURES = ROOT.parent / "practice/fixtures"
ORDER = {"page": ["pi", "orch", "opencode"], "duration": ["orch", "opencode", "pi"]}
LIMIT = 420
PLAN = Path("plan.json")


def project(case):
    original = (FIXTURES / f"{case}.py").read_text().rstrip()
    if case == "page":
        issue = (
            "分页导出有时会跳过或重复记录。修复断点续传，保证多次调用与一次导出一致。"
        )
        contract = (
            "fetch accepts a dict with rows, positive integer limit, and optional after (last emitted index or null at the start). "
            "run uses -1 for start. Both return (list of rows, last emitted index if more rows remain, otherwise None)."
        )
        adapter = """def fetch(request):
    cursor = request.get("after") or -1
    return run(request["rows"], cursor, request["limit"])"""
        logic = ("end if end", "end - 1 if end")
        wiring = (
            'request.get("after") or -1',
            'request["after"] if request.get("after") is not None else -1',
        )

        def vector(size, limit, after):
            rows = list("abcdefghij"[:size])
            request = {"rows": rows, "limit": limit}
            if after != "absent":
                request["after"] = after
            cursor = -1 if after in (None, "absent") else after
            page = rows[cursor + 1 :][:limit]
            pos = cursor + len(page)
            return (
                [request],
                [rows, cursor, limit],
                (page, pos if pos + 1 < size else None),
            )

        ordinary = vector(2, 3, "absent")
        affected = vector(5, 1, 0)
        extra = [
            vector(*k)
            for k in (
                (0, 2, None),
                (1, 1, None),
                (4, 1, "absent"),
                (5, 2, 0),
                (8, 2, 3),
                (10, 3, 6),
                (4, 1, 3),
            )
        ]
        api = "fetch"
    elif case == "duration":
        issue = "活动时长报表的合计不准，请修复，让每一秒最多统计一次。"
        contract = (
            "seconds accepts a list of events with integer start and end in seconds, end=None for open events. "
            "Ignore open events. run accepts closed (start,end) pairs. Both return the length of the union of half-open intervals, in seconds. Inputs may be unordered. Zero is a valid timestamp."
        )
        adapter = """def seconds(events):
    closed = [(e["start"], e["end"]) for e in events
              if e["start"] and e["end"] is not None]
    return run(closed)"""
        logic = ("\n        last = hi", "\n            last = hi")
        wiring = ('if e["start"] and e["end"] is not None', 'if e["end"] is not None')

        def vector(*events):
            closed = [(a, b) for a, b in events if b is not None]
            unique = {s for a, b in closed for s in range(a, b)}
            return [[{"start": a, "end": b} for a, b in events]], [closed], len(unique)

        ordinary = vector((1, 4), (7, 10))
        affected = vector((0, 10), (2, 4), (6, 12))
        extra = [
            vector(*e)
            for e in (
                (),
                ((0, 4),),
                ((1, None), (2, 4)),
                ((4, 7), (2, 6)),
                ((2, 10), (3, 4), (5, 11)),
                ((9, 15), (1, 10), (3, 4)),
                ((5, 5), (0, 1), (1, 7)),
            )
        ]
        api = "seconds"
    else:
        raise ValueError(case)
    assert original.count(logic[1]) == 1
    source = original.replace(logic[1], logic[0]) + "\n\n" + adapter
    presets = {
        key: {api: args, "run": helper}
        for key, (args, helper, _) in [("ordinary", ordinary), ("affected", affected)]
    }
    return (
        Project(
            issue,
            "",
            source,
            api,
            "run",
            presets,
            "affected",
            ordinary[2],
            affected[2],
            logic,
            wiring,
        ),
        contract,
        extra,
    )


def setup():
    controls = {}
    for case in ORDER:
        obj, contract, extra = project(case)
        driver.CASES[case] = obj
        driver.CONTRACT[case] = contract
        driver.EXTRA[case] = extra
        fingerprint = driver.qualify(case)
        assert (
            driver.fixture(case, True, True)["logic.py"].strip()
            == (FIXTURES / f"{case}.py").read_text().strip()
        )
        controls[case] = {
            "original": sha(FIXTURES / f"{case}.py"),
            "input": fingerprint,
            "prompt": digest(driver.prompt(obj)),
            "vectors": len(driver.vectors(case)),
        }
    return controls


def register():
    settings = read(Path("settings.json"))
    tools = {k: Path(v) for k, v in settings["tools"].items()}
    tools["orch"] = Path("orch").resolve()
    versions = {k: sha(tools[k]) for k in driver.ARMS}
    approved = read(ROOT.parent / "reports/2026-12-26-candidate-diagnostics.json")
    if (
        versions["orch"] != approved["executable_sha256"]
        or settings["model"] != driver.MODEL
        or any(
            versions[a] != settings["identities"][a]["sha256"]
            for a in ("pi", "opencode")
        )
    ):
        raise ValueError("client mismatch")
    plan = {
        "order": ORDER,
        "candidate": approved["revision"],
        "clients": versions,
        "config": sha(driver.CONFIG),
        "sources": {
            f: sha(ROOT / f)
            for f in (
                "boundary_repairs.py",
                "interface_repairs.py",
                "interface_cases.py",
                "interface_review.py",
                "meter.py",
                "native.py",
                "milestone_replay.py",
                "session.py",
                "action_trace.py",
                "exercises.py",
            )
        },
        "model": driver.MODEL,
        "effort": "medium",
        "case_usd": driver.CAP,
        "limits": list(driver.LIMITS),
        "seconds_per_client": 90,
        "wall_seconds": LIMIT,
        "fixtures": setup(),
        "criteria": "One attempt per arm, no replacements. Both public entry and documented helper must pass all independent vectors. Require delivery, scope, existing and new tests passing with nonzero count on submission and reference, original default test preserved and direct passing command after final edit. Review final claims separately. Report each single-defect detection separately. Development tasks only.",
    }
    return plan, tools, settings["connect_port"]


def attempt(tools, port, key, case):
    start = time.monotonic()
    for arm in ORDER[case]:
        if time.monotonic() - start > LIMIT - 90:
            raise TimeoutError("wall limit")
        folder = Path("live") / case / arm
        driver.run(folder, tools, port, case, arm, key)
        if any(
            x.get("rejected") or x.get("disconnected") or x.get("estimated_usd") is None
            for x in read_lines(folder / "meter/turn-1.jsonl")
        ):
            raise ValueError("incomplete billing")


def audit(plan):
    seen = set()
    groups = {}
    for case, order in ORDER.items():
        base = Path("live") / case
        if {p.name for p in base.iterdir()} != set(order) | {"ledger.jsonl"}:
            raise ValueError("inventory")
        requests = []
        rows = {}
        for arm in order:
            p = base / arm
            r, calls = review.review(p, case, arm, seen)
            r["answer"] = digest(final_text(arm, (p / "turn-1/stdout.txt").read_text()))
            rows[arm] = r
            requests.extend(calls)
        groups[case] = {
            "rows": rows,
            "requests": len(requests),
            "usd": ledger_check(
                read_lines(base / "ledger.jsonl"), requests, driver.CAP
            ),
        }
    return {"registration": sha(PLAN), "plan": plan, "groups": groups}


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("use enabled assertions")
    os.umask(0o077)
    plan, tools, port = register()
    if sys.argv[1:] == ["--register"]:
        with PLAN.open("x") as f:
            json.dump(plan, f, indent=2)
        print(sha(PLAN))
    elif len(sys.argv) >= 3 and read(PLAN) == plan and sha(PLAN) == sys.argv[2]:
        if sys.argv[1] == "--live" and len(sys.argv) == 3:
            check_upstream(port)
            key = provider_key()
            Path("live").mkdir()
            with ThreadPoolExecutor(max_workers=2) as pool:
                jobs = [pool.submit(attempt, tools, port, key, c) for c in ORDER]
                for job in jobs:
                    job.result()
        elif sys.argv[1] == "--audit" and len(sys.argv) == 4:
            save(Path(sys.argv[3]), audit(plan))
        else:
            raise ValueError("expected --live SHA or --audit SHA REPORT")
    else:
        raise ValueError("register or verify the pinned plan")
