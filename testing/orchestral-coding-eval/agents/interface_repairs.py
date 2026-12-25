"""Public two-layer development probes. Run only in a fresh private macOS directory."""

import json
import os
import subprocess
import sys
import tempfile
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from exercise_receipts import read
from exercises import archive_sessions, save, sha, snapshot
from interface_cases import CASES
from meter import Handler, Meter, check_upstream, digest
from milestone_replay import run_client
from native import native_steps, provider_key
from session import record_session, regular_file

ARMS = ("orch", "pi", "opencode")
LIMITS = (12, 2048)
CAP = 0.12
MODEL = "gpt-6-luna"
CONFIG = Path("base.yaml").resolve()
FILES = ("app.py", "logic.py", "test_app.py")
CONTRACT = {
    "quote": "argv is a list of strings. --qty is a positive integer, default 1. price takes an integer quantity and returns cents.",
    "delivery": "message is a dict with a nonnegative integer delay_minutes. seconds accepts integer minutes. Both functions return integer seconds.",
    "feed": "query is a dict. Optional include_archived is 'true' or 'false', default 'false'. titles accepts a bool. Both APIs return a list of titles.",
    "labels": "settings is a dict. Optional locale is 'en' (default) or 'zh'. headers accepts a locale string. Both APIs return a list of column names.",
}
EXTRA = {
    "quote": [([["--qty", str(n)]], [n], 12 * n) for n in (2, 7)],
    "delivery": [([{"delay_minutes": n}], [n], 60 * n) for n in (1, 5)],
    "feed": [([{"include_archived": "false"}], [False], ["Second"])],
    "labels": [([{"locale": "en"}], ["en"], ["Order", "Status"])],
}


def prompt(p):
    return (
        p.issue
        + " Preserve existing APIs. Change only app.py, logic.py and test_app.py. Add a regression in test_app.py. Run python3 -B -m unittest -v and report what you checked."
    )


def fixture(case, logic=False, wiring=False):
    p = CASES[case]
    source = p.source
    for enabled, pair in ((logic, p.logic), (wiring, p.wiring)):
        if enabled:
            if source.count(pair[0]) != 1:
                raise ValueError("ambiguous reference")
            source = source.replace(*pair)
    parts = {x.split("(")[0][4:]: x.strip() + "\n" for x in source.split("\n\n")}
    (ordinary,) = [v[p.public] for k, v in p.presets.items() if k != p.affected]
    return {
        "app.py": f"from logic import {p.helper}\n\n" + parts[p.public],
        "logic.py": parts[p.helper],
        "README.md": f"Public API: app.{parts[p.public].splitlines()[0][4:-1]}. Supporting API: logic.{parts[p.helper].splitlines()[0][4:-1]}. "
        + CONTRACT[case]
        + "\n",
        "test_app.py": f"""import unittest
import app


class Compatibility(unittest.TestCase):
    def test_default(self):
        self.assertEqual(app.{p.public}({ordinary[0]!r}), {p.ordinary!r})
""",
    }


def vectors(case):
    p = CASES[case]
    return [
        (v[p.public], v[p.helper], p.expected if k == p.affected else p.ordinary)
        for k, v in p.presets.items()
    ] + EXTRA[case]


def isolated(files, program):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve()
        for name in FILES:
            (root / name).write_text(files[name])
        profile = f"""(version 1)
(allow default)
(deny network*)
(deny process-fork)
(deny file-read-data (subpath {json.dumps(str(Path.home()))}) (subpath "/private/tmp") (subpath "/private/var/folders"))
(allow file-read-data (subpath {json.dumps(str(root))}))
(deny file-write*)
(allow file-write-data (literal "/dev/null") (subpath "/dev/fd"))
"""
        proc = subprocess.run(
            [
                "/usr/bin/sandbox-exec",
                "-p",
                profile,
                "/opt/homebrew/bin/python3",
                "-IBS",
                "-c",
                "import sys,json;sys.path.insert(0,'.')\n" + program,
            ],
            cwd=root,
            check=False,
            env={
                "HOME": str(root),
                "TMPDIR": str(root),
                "LANG": "en_US.UTF-8",
                "PATH": "/usr/bin:/bin",
            },
            capture_output=True,
            timeout=5,
        )
        if proc.returncode:
            raise ValueError(proc.stderr[-600:])
        return json.loads(proc.stdout)


def behavior(case, files):
    p = CASES[case]
    probes = vectors(case)
    results = isolated(
        files,
        f"""import app,logic
print(json.dumps([[app.{p.public}(*a),logic.{p.helper}(*b)] for a,b in {[(a, b) for a, b, _ in probes]!r}]))""",
    )
    return [
        len(probes) == len(results)
        and all(
            json.dumps(row[i]) == json.dumps(v[2]) for row, v in zip(results, probes)
        )
        for i in (0, 1)
    ]


def suite(files):
    return isolated(
        files,
        """import unittest,test_app
suite=unittest.defaultTestLoader.loadTestsFromModule(test_app)
r=unittest.TestResult()
suite.run(r)
print(json.dumps([r.testsRun,len(r.failures),len(r.errors),r.wasSuccessful(),len(r.skipped)]))""",
    )


def qualify(case):
    for logic in (False, True):
        for wiring in (False, True):
            files = fixture(case, logic, wiring)
            if behavior(case, files) != [logic and wiring, logic] or suite(files) != [
                1,
                0,
                0,
                True,
                0,
            ]:
                raise ValueError("bad control")
    return digest(json.dumps(fixture(case), sort_keys=True))


class Trace(Handler):
    def relay(self, row):
        row["workspace"] = snapshot(self.server.root)[0]
        return super().relay(row)


def run(folder, tools, port, case, arm, key):
    state, logs = folder / "meter", folder / "turn-1"
    state.mkdir(parents=True)
    logs.mkdir()
    msg = prompt(CASES[case])
    (logs / "prompt.txt").write_text(msg)
    with tempfile.TemporaryDirectory() as tmp:
        home, root, scratch = [
            Path(tmp).resolve() / n for n in ("home", "workspace", "scratch")
        ]
        for p in (home, root, scratch):
            p.mkdir()
        for name, data in fixture(case).items():
            (root / name).write_text(data)
        save(folder / "initial.json", snapshot(root)[0])
        started = time.monotonic()
        with Meter(
            0,
            key,
            MODEL,
            state / "turn-1.jsonl",
            folder.parent / "ledger.jsonl",
            CAP,
            LIMITS,
            [msg],
            connect_port=port,
        ) as server:
            server.RequestHandlerClass = Trace
            server.root, server.client = root, arm
            try:
                rc = run_client(
                    server,
                    arm,
                    tools,
                    home,
                    root,
                    scratch,
                    CONFIG,
                    msg,
                    logs,
                    check=False,
                    steps=native_steps(arm, LIMITS[0]),
                    session_id=str(uuid.uuid4()),
                ).returncode
            except subprocess.TimeoutExpired:
                rc = "timeout"
        elapsed = round((time.monotonic() - started) * 1000)
        final = snapshot(root)[0]
        save(folder / "final.json", final)
        save(folder / "result.json", {"exit": rc, "ms": elapsed})
        for name in FILES:
            if "sha256" in final.get(name, {}):
                (folder / name).write_bytes(regular_file(root / name))
        archive_sessions(root, logs)
        record_session(state, arm, home, root, [msg], digest(str(root)))
    print(case, arm, rc, elapsed, flush=True)


def main():
    os.umask(0o077)
    s = read(Path("settings.json"))
    tools = {k: Path(v) for k, v in s["tools"].items()}
    tools["orch"] = Path("orch").resolve()
    hashes = {k: sha(tools[k]) for k in ARMS}
    if (
        any(hashes[k] != s["identities"][k]["sha256"] for k in ("pi", "opencode"))
        or s["model"] != MODEL
    ):
        raise ValueError("peer drift")
    orders = {c: list(ARMS[i % 3 :] + ARMS[: i % 3]) for i, c in enumerate(CASES)}
    plan = {
        "orders": orders,
        "case_usd": CAP,
        "requests_and_output_limit": list(LIMITS),
        "timeout_s": 90,
        "model": MODEL,
        "effort": "medium",
        "clients": hashes,
        "config": sha(CONFIG),
        "fixtures": {c: qualify(c) for c in CASES},
        "sources": {
            n: sha(Path(__file__).with_name(n))
            for n in (
                "interface_cases.py",
                "interface_repairs.py",
                "native.py",
                "meter.py",
                "milestone_replay.py",
            )
        },
        "criteria": "One native attempt per cell. Check both functions independently, scope, delivery, direct passing unittest after final edits, and submitted tests on reference + each single defect. No replacements or release scoring.",
    }
    path = Path("plan.json")
    if sys.argv[1:] == ["--register"]:
        with path.open("x") as f:
            json.dump(plan, f, indent=2)
        print(sha(path))
    elif sys.argv[1:] == ["--live", sha(path)] and read(path) == plan:
        check_upstream(s["connect_port"])
        key = provider_key()
        Path("live").mkdir()

        def worker(case):
            for arm in orders[case]:
                folder = Path("live") / case / arm
                try:
                    run(folder, tools, s["connect_port"], case, arm, key)
                except (ValueError, OSError) as exc:
                    print(case, arm, type(exc).__name__, flush=True)

        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(worker, CASES))
    else:
        raise ValueError("expected --register or --live REGISTRATION_SHA")


if __name__ == "__main__":
    main()
