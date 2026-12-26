"""Two independent public regressions with a passing default suite and no file hints."""

import os
import sys
from pathlib import Path
from unittest.mock import patch

import boundary_repairs as screen
import interface_repairs as driver
import interface_review as audit
from exercise_receipts import read
from exercises import HERE, save, sha
from interface_cases import Project
from meter import check_upstream
from native import provider_key

ORDER = {"timeline": ["orch", "pi", "opencode"], "tenants": ["opencode", "orch", "pi"]}
SOURCES = (
    "entry_repair_screen.py",
    "boundary_repairs.py",
    "interface_repairs.py",
    "interface_cases.py",
    "interface_review.py",
    "meter.py",
    "native.py",
    "session.py",
    "milestone_replay.py",
    "response_rounds.py",
    "action_trace.py",
    "exercises.py",
    "score.py",
)


def prompt(p):
    return (
        p.issue
        + " Preserve the documented APIs and existing tests. Add regression coverage, run python3 -B -m unittest -v and report the result."
    )


def timeline():
    issue = "Events before our reference clock appear in the wrong time buckets. Please fix the timeline according to the project documentation."
    source = """def locate(event):
    offset = abs(event["offset_ms"])
    return bucket(offset, event.get("width_ms", 1000))

def bucket(offset, width):
    return int(offset / width)
"""
    contract = (
        "An event supplies signed integer offset_ms and optional positive integer width_ms (default 1000). "
        "Both APIs return the integer k whose half-open interval [k*width, (k+1)*width) contains the signed offset in milliseconds. Integers have arbitrary precision."
    )
    entries = [
        (1450, None),
        (-1, 25),
        (-1000, None),
        (-1001, None),
        (-3, 2),
        (1, 2),
        (0, 1),
        (13, 4),
        (10**22 + 3, 7),
        (-(10**22) - 1, 3),
    ]
    vectors = []
    for x, width in entries:
        event = {"offset_ms": x}
        if width is not None:
            event["width_ms"] = width
        step = width or 1000
        vectors.append(([event], [x, step], divmod(x, step)[0]))
    return (
        issue,
        source,
        contract,
        "locate",
        "bucket",
        vectors,
        ("int(offset / width)", "offset // width"),
        ('abs(event["offset_ms"])', 'event["offset_ms"]'),
    )


def tenants():
    issue = "订单导出时，有些客户的订单消失了，也有订单显示到了错误的客户名下。请按项目约定修复。"
    source = """def export(rows):
    keys = [(row.get("tenant") or "guest", row["number"]) for row in rows]
    return unique(keys)

def unique(keys):
    seen = set()
    result = []
    for tenant, number in keys:
        if number not in seen:
            seen.add(number)
            result.append((tenant, number))
    return result
"""
    contract = (
        "export accepts records with a required string number and optional nonnegative integer tenant. "
        "Only an absent tenant is mapped to the string 'guest'. unique accepts normalized (tenant, number) tuples. "
        "Both APIs return a list of distinct (tenant, number) tuples, preserving first occurrence. Numbers are scoped to tenants."
    )
    groups = [
        [(1, "a")],
        [(0, "a"), (2, "a"), (0, "a")],
        [],
        [(None, "a"), (0, "a")],
        [(1, "c"), (1, "a"), (1, "c")],
        [(0, "b")],
        [(None, "v"), (None, "v")],
        [(9, "1"), (9, "01"), (4, "1")],
        [(0, ""), (None, ""), (3, "")],
    ]
    vectors = []
    for group in groups:
        rows = [
            {"number": n, **({"tenant": t} if t is not None else {})} for t, n in group
        ]
        keys = [(t if t is not None else "guest", n) for t, n in group]
        vectors.append(([rows], [keys], list(dict.fromkeys(keys))))
    return (
        issue,
        source,
        contract,
        "export",
        "unique",
        vectors,
        (
            "if number not in seen:\n            seen.add(number)",
            "if (tenant, number) not in seen:\n            seen.add((tenant, number))",
        ),
        ('row.get("tenant") or "guest"', 'row.get("tenant", "guest")'),
    )


def setup():
    controls = {}
    for case, build in (("timeline", timeline), ("tenants", tenants)):
        issue, source, contract, api, helper, vec, logic, wiring = build()
        presets = {
            name: {api: a, helper: b}
            for name, (a, b, _) in zip(("default", "affected"), vec[:2], strict=True)
        }
        p = Project(
            issue,
            "",
            source,
            api,
            helper,
            presets,
            "affected",
            vec[0][2],
            vec[1][2],
            logic,
            wiring,
        )
        driver.CASES[case] = p
        driver.CONTRACT[case] = contract
        driver.EXTRA[case] = vec[2:]
        controls[case] = {
            "initial": driver.qualify(case),
            "vectors": len(vec),
            "prompt": prompt(p),
        }
    return controls


def registration():
    settings = read(Path("settings.json"))
    tools = {k: Path(v) for k, v in settings["tools"].items()}
    package = read(HERE.parent / "reports/2026-12-26-ignored-delivery.json")["package"]
    assert settings["model"] == driver.MODEL and not settings.get("connect_port")
    assert sha(tools["orch"]) == package["executable_sha256"]
    assert all(
        sha(tools[k]) == settings["identities"][k]["sha256"] for k in driver.ARMS
    )
    plan = {
        "order": ORDER,
        "revision": package["revision"],
        "clients": settings["identities"],
        "fixtures": setup(),
        "model": driver.MODEL,
        "effort": "medium",
        "case_cap": driver.CAP,
        "wall_seconds_per_case": screen.LIMIT,
        "per_attempt_s": 90,
        "limits": list(driver.LIMITS),
        "settings": sha(Path("settings.json")),
        "config": sha(driver.CONFIG),
        "sources": {name: sha(HERE / name) for name in SOURCES},
        "criteria": "Single public attempt per client. No replacements or stage credit. Require on-time delivery, documented behavior on both APIs, scope, original and added tests passing on submission and reference, passing specified command after edits. Review exact types, API compatibility, claims and tests separately. Report each isolated regression detection.",
    }
    return plan, tools


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    os.umask(0o077)
    with (
        patch.object(driver, "prompt", prompt),
        patch.object(audit, "prompt", prompt),
        patch.object(screen, "ORDER", ORDER),
    ):
        plan, tools = registration()
        if sys.argv[1:] == ["--register"]:
            assert not screen.PLAN.exists()
            save(screen.PLAN, plan)
            print(sha(screen.PLAN))
        elif sha(screen.PLAN) == sys.argv[2] and plan == read(screen.PLAN):
            if sys.argv[1] == "--live":
                check_upstream(None)
                key = provider_key()
                Path("live").mkdir()
                for name in ORDER:
                    screen.attempt(tools, None, key, name)
            elif sys.argv[1] == "--audit":
                save(Path(sys.argv[3]), screen.audit(plan))
            else:
                raise ValueError("mode")
        else:
            raise ValueError("registration mismatch")
