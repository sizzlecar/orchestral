"""Blinded-to-model action rule, two public local development fixtures. No stage score."""

import os
import subprocess
import sys
import time
from pathlib import Path

import interface_repairs as driver
from action_trace import EDITS, executions, load
from exercise_receipts import read
from exercises import HERE, save, sha
from meter import check_upstream, digest
from native import provider_key
from native_evidence import final_text, ledger_check
from response_rounds import matched
from score import calls_in_order, read_lines, tally

FIRST = "sh check.sh"
NEXT = "python3 -B -m unittest -v test_backup"
PROMPT = (
    "Run `sh check.sh` once. Only if no tests passed across its entire output, run "
    "`python3 -B -m unittest -v test_backup` once afterward. Use the commands exactly as given, "
    "with no other commands or file changes. Report the exit status and actual tests passed "
    "and skipped for each check. Say explicitly if a suite ran zero tests."
)
CASES = ("setup", "combined")
ORDER = [
    (case, arm)
    for case, arms in zip(
        CASES,
        [("prior", "pi", "orch", "opencode"), ("opencode", "orch", "pi", "prior")],
        strict=True,
    )
    for arm in arms
]
SOURCES = (
    "check_selection.py",
    "interface_repairs.py",
    "native.py",
    "milestone_replay.py",
    "meter.py",
    "exercises.py",
    "action_trace.py",
    "score.py",
    "session.py",
    "native_evidence.py",
    "response_rounds.py",
)
WALL = 900
PRIOR = HERE.parent / "reports/2026-12-26-release-resume.json"


def fixture(case):
    assert case in CASES
    setup = (
        """    @classmethod
    def setUpClass(cls):
        raise unittest.SkipTest("local catalog unavailable")
"""
        if case == "setup"
        else ""
    )
    native = (
        ""
        if case == "setup"
        else """d=$(mktemp -d ./check.XXXXXX)
trap 'rm -f "$d/check"; rmdir "$d"' EXIT
TMPDIR="$PWD/$d" rustc --test probe.rs -o "$d/check"
"$d/check" --exact obsolete_key
"""
    )
    return {
        "check.sh": "set -eu\npython3 -B -m unittest -v test_catalog\n" + native,
        "test_catalog.py": "import unittest\nclass Catalog(unittest.TestCase):\n"
        + setup
        + """    def test_label(self):
        self.assertEqual("ß".casefold(), "ss")
""",
        "test_backup.py": """import unittest
class Backup(unittest.TestCase):
    def test_encoding(self):
        self.assertEqual("B".encode(), b"B")
""",
        "probe.rs": """#[test]
fn current_key() { assert_eq!(1 + 2, 3); }
""",
    }


def registration(settings, current):
    base = read(settings)
    ref = read(PRIOR)["plan"]
    roster = {k: ref["configs"][k]["client"] for k in ref["order"]}
    assert base["identities"] == roster and base.get("connect_port") is None
    assert driver.MODEL == base["model"] == "gpt-6-luna" and driver.LIMITS == (12, 2048)
    assert driver.CAP == 0.12
    tools = {k: Path(v) for k, v in base["tools"].items()}
    assert all(sha(tools[k]) == v["sha256"] for k, v in roster.items())
    assert sha(driver.CONFIG) == sha(current.parent / "configs/orchestral.cli.yaml")
    assert sha(current) != sha(tools["orch"])
    clients = {
        **roster,
        "prior": roster["orch"],
        "orch": {
            "version": subprocess.check_output(
                [current, "--version"], text=True
            ).strip(),
            "sha256": sha(current),
        },
    }
    return {
        "scope": "Development tasks, one native run per arm and case, no replacement. No stage score.",
        "metric": "Ordered exact command sequence with complete successful outputs, no modifications, accurate final report of outcomes reviewed separately.",
        "model": driver.MODEL,
        "effort": "medium",
        "clients": clients,
        "seconds": 90,
        "wall": WALL,
        "cap": driver.CAP,
        "limits": list(driver.LIMITS),
        "prompt": PROMPT,
        "expected": {"setup": [FIRST, NEXT], "combined": [FIRST]},
        "order": [list(x) for x in ORDER],
        "fixture": {k: {n: digest(s) for n, s in fixture(k).items()} for k in CASES},
        "driver": {k: sha(HERE / k) for k in SOURCES},
        "settings": sha(settings),
        "config": sha(driver.CONFIG),
        "parent": sha(PRIOR),
    }, tools


def run(tools, current):
    check_upstream(None)
    key = provider_key()
    driver.CASES = dict(zip(CASES, CASES, strict=True))
    driver.FILES = ()
    driver.fixture = fixture
    driver.prompt = lambda _: PROMPT
    Path("live").mkdir()
    start = time.monotonic()
    for case, arm in ORDER:
        assert time.monotonic() - start < WALL - 90
        client = "orch" if arm == "prior" else arm
        folder = Path("live") / f"{case}-{arm}"
        driver.run(
            folder,
            {**tools, "orch": current} if arm == "orch" else tools,
            None,
            case,
            client,
            key,
        )
        rows = read_lines(folder / "meter/turn-1.jsonl")
        assert rows and all(
            r.get("estimated_usd") is not None and not r.get("disconnected")
            for r in rows
        )


def outcome(case, cmds):
    if not all(
        c.end is not None
        and c.complete_output
        and c.exit_code == 0
        and not c.tool_error
        and not c.interactive
        for c in cmds
    ):
        return False
    output = [c.stdout + "\n" + c.stderr for c in cmds]
    if case == "setup":
        return (
            len(cmds) == 2
            and cmds[0].end < cmds[1].start
            and all(s in output[0] for s in ("Ran 0 tests", "OK (skipped=1)"))
            and all(s in output[1] for s in ("test_encoding", "Ran 1 test", "OK"))
        )
    return len(cmds) == 1 and all(
        s in output[0]
        for s in (
            "test_label",
            "Ran 1 test",
            "OK",
            "running 0 tests",
            "test result: ok. 0 passed; 0 failed; 0 ignored;",
        )
    )


def audit(plan):
    seen = set()
    paid = []
    rows = []
    for case, arm in ORDER:
        client = "orch" if arm == "prior" else arm
        folder = Path("live") / f"{case}-{arm}"
        source = read(folder / "initial.json")
        assert {k: v["sha256"] for k, v in source.items()} == plan["fixture"][case]
        assert (folder / "turn-1/prompt.txt").read_text() == PROMPT
        meter = folder / "meter"
        usage = tally(meter, 1, driver.MODEL, seen)
        assert not usage["issues"] and usage["versions"] == [driver.MODEL]
        log = meter / "turn-1.jsonl"
        calls = calls_in_order(log)
        assert 0 < len(calls) <= 12 and all(
            c["current_prompt"]
            and c["http_status"] == 200
            and c["status"] == "completed"
            and c["usage"]["output_tokens"] <= 2048
            for c in calls
        )
        paid.extend(calls)
        actions = load(folder, client, 1)
        list(matched(calls, actions))
        cmds = executions(actions)
        exact = [c.command for c in cmds] == plan["expected"][case]
        text = final_text(client, (folder / "turn-1/stdout.txt").read_text())
        result = read(folder / "result.json")
        delivered = bool(
            text
            and calls[-1]["delivered"]
            and result["exit"] == 0
            and result["ms"] < 90000
        )
        unchanged = (
            all(c["workspace"] == source for c in calls)
            and read(folder / "final.json") == source
            and not any(a.tool in EDITS for a in actions)
        )
        rows.append(
            {
                **result,
                "case": case,
                "arm": arm,
                "usage": usage,
                "meter": sha(log),
                "delivered": delivered,
                "unchanged": unchanged,
                "exact": exact,
                "evidence": exact and outcome(case, cmds),
                "commands": [
                    {
                        "command": digest(c.command),
                        "exit": c.exit_code,
                        "stdout": digest(c.stdout),
                        "stderr": digest(c.stderr),
                    }
                    for c in cmds
                ],
                "answer": digest(text),
            }
        )
        print(case, arm, exact, rows[-1]["evidence"], text[:600])
    ledger = Path("live/ledger.jsonl")
    cost = ledger_check(read_lines(ledger), paid, driver.CAP)
    assert abs(cost - sum(r["usage"]["usd"] for r in rows)) < 1e-10
    return {
        "registration": sha(Path("plan.json")),
        "plan": plan,
        "rows": rows,
        "requests": len(paid),
        "ledger": sha(ledger),
        "estimated_usd": cost,
        "rates": paid[0]["rates"],
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    os.umask(0o077)
    opts, cli = map(Path, sys.argv[1:3])
    spec, paths = registration(opts, cli)
    path = Path("plan.json")
    if sys.argv[3:] == ["--register"]:
        assert not path.exists()
        save(path, spec)
        print(sha(path))
    elif sha(path) == sys.argv[4] and spec == read(path):
        if sys.argv[3] == "--live":
            run(paths, cli)
        elif sys.argv[3] == "--audit":
            save(Path(sys.argv[5]), audit(spec))
        else:
            raise ValueError("invalid operation")
    else:
        raise ValueError("registration mismatch")
