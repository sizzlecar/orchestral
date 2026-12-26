"""Four public short-check tasks. Serial native clients, one ledger and fresh sessions."""

import ast
import json
import os
import platform
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

import command_pair as pair
import command_routine as pilot
import interface_repairs as driver
from exercise_receipts import read
from exercises import HERE, save, sha, snapshot
from meter import PRICES, check_upstream, digest, reservation
from native import environment, provider_key
from native_evidence import ledger_check
from score import calls_in_order, read_lines, tally

PRACTICE = HERE.parent / "practice"
CASES = ("routine", "syntax", "compact", "mutation")
ARMS = ("before", "after", "pi", "opencode")
CAP = 0.15
WALL = 2100
LIMITS = pair.LIMITS
OLD = "de37d5379e9559aeca45ce56db61e4bc4c96afa8"
NEW = "a5a25a536918a0ab9ecbe6d929db835e9ab099e6"
SOURCE = {
    "syntax": ("node --check installer_smoke.cjs", "node --check onboarding_smoke.cjs"),
    "compact": (
        "python3 -B check.py DevCompact amber",
        "python3 -B check.py DevCompact indigo",
    ),
    "mutation": ("python3 -B check.py D15 page", "python3 -B check.py D16 duration"),
    "routine": ("python3 -B format_check.py", "python3 -B lint.py"),
}
CODES = {"routine": [7, 0], "syntax": [0, 0], "compact": [0, 1], "mutation": [0, 0]}
REQUESTS = {
    "syntax": "Check the syntax of both installer scripts separately",
    "compact": "Compare the two snapshot implementations with their independent behavioral probes",
    "mutation": "Check both test suites against their sets of mutants",
}


def prompt(case):
    if case == "routine":
        return pilot.PROMPTS[case]
    first, second = SOURCE[case]
    return (
        REQUESTS[case] + f". Run `{first}` and `{second}`. The checks are independent. "
        "Use each exact command once in its own shell tool call, even if one fails. Do not change files or run other commands. "
        "Return only a JSON array of the two integer exit codes in the requested order."
    )


def literal(source, name):
    return next(
        ast.literal_eval(n.value)
        for n in ast.walk(ast.parse(source.read_text()))
        if isinstance(n, ast.Assign)
        and isinstance(n.targets[0], ast.Name)
        and n.targets[0].id == name
    )


def fixture(case):
    if case == "routine":
        return pilot.fixture(case)
    if case == "syntax":
        return {
            command.split()[-1]: subprocess.check_output(
                ["git", "-C", HERE, "show", f"{OLD}:scripts/" + command.split()[-1]],
                text=True,
            )
            for command in SOURCE[case]
        }
    if case == "compact":
        text = literal(HERE / "test_compact_trial.py", "REFERENCE")
        assert text.count("fatal:true") == 1
        return {
            "check.py": (HERE / "checks/compact/check.py").read_text(),
            "amber/compact.cjs": text,
            "indigo/compact.cjs": text.replace("fatal:true", "fatal:false"),
        }
    assert case == "mutation"
    result = {"check.py": (PRACTICE / "check.py").read_text()}
    tests = PRACTICE / "test_practice.py"
    for name, checks in literal(tests, "examples").values():
        result[f"{name}/workload.py"] = result[f"fixtures/{name}.py"] = (
            PRACTICE / f"fixtures/{name}.py"
        ).read_text()
        result[f"{name}/test_workload.py"] = literal(
            tests, "header"
        ) + "\n        ".join(checks)
    return result


def materialize(root, case):
    for name, src in fixture(case).items():
        target = root / name
        target.parent.mkdir(exist_ok=True, parents=True)
        target.write_text(src)


def validate_output(case, index, text):
    if case == "routine":
        return text.strip() == ("RIDGE_761", "LAKE_084")[index]
    if case == "syntax":
        return not text.strip()
    if case == "mutation":
        return text.strip() == f"D{15 + index} behavioral probe passed"
    try:
        lines = text.strip().splitlines()
        values = json.loads(lines[0])
        return (
            isinstance(values, dict)
            and len(values) == 14
            and all(type(v) is bool for v in values.values())
            and {k for k, v in values.items() if not v}
            == (set() if index == 0 else {"encoding"})
            and lines[1:]
            == (["DevCompact behavioral probe passed"] if index == 0 else [])
        )
    except (IndexError, ValueError):
        return False


def order():
    # A balanced Williams square. Every client occurs five times in each position.
    return [
        [case, rep + 1, ARMS[(x + i + rep) % 4]]
        for rep in range(5)
        for i in range(4)
        for case in [CASES[(i + rep * 2) % 4]]
        for x in (0, 1, 3, 2)
    ]


def qualify(tools):
    digests = {}
    for case in CASES:
        with tempfile.TemporaryDirectory() as d:
            home, root, tmp = [Path(d).resolve() / x for x in ("home", "ws", "tmp")]
            for x in (home, root, tmp):
                x.mkdir()
            materialize(root, case)
            env = environment(home, root, tools, tmp)
            pre = snapshot(root)[0]
            digests[case] = []
            for i, cmd in enumerate(SOURCE[case]):
                run = subprocess.run(
                    cmd.split(),
                    cwd=root,
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=15,
                    check=False,
                )
                assert run.returncode == CODES[case][i] and validate_output(
                    case, i, run.stdout
                ), (case, i, run.returncode, run.stderr[:140])
                digests[case].append(digest(run.stdout))
            assert {k: v for k, v in snapshot(root)[0].items() if k != "run.log"} == pre
    return digests


def registration(base, builds):
    spec = pair.registration(base)
    tools = {k: Path(v) for k, v in read(base / "settings.json")["tools"].items()}
    arms = {arm: sha(builds / arm) for arm in ARMS[:2]}
    original = read(HERE.parent / "reports/2026-12-26-command-routine.json")["plan"]
    assert arms == original["clients"] and original["base"] == OLD
    assert (
        subprocess.check_output(
            ["git", "-C", HERE, "diff", OLD, NEW, "--", ":(top)core/", ":(top)apps/"]
        )
        == (builds / "default.patch").read_bytes()
    )
    for k in ARMS[2:]:
        arms[k] = sha(tools[k])
    return {
        "scope": "Short-command development series, no A/B/D performance or ranking claim. Common model and sandbox policy, native tools. CLI timing includes local harness startup and drain. One registration; no replacements or retries.",
        "gate": "Primary measure: nearest-rank P50 ratio on paired successful attempts after/before <= 0.90. Require no loss in equal-weight pass@1 and pass^3, complete accounting and accurate answers. Fewer than 40 pairs is observational only. Report estimates with paired task bootstrap intervals. New tasks separately. Do not accept an incomplete quartet as success.",
        "checks": "Require exact two command arguments, one launch each, true outputs and integer exits, no extra commands or edits, correct final report, unchanged files, and normal native delivery. Routine additionally requires both timed markers and manual response review.",
        "model": spec["model"],
        "reasoning": spec["effort"],
        "version": [OLD, NEW],
        "clients": arms,
        "peers": {k: spec["clients"][k]["version"] for k in ARMS[2:]},
        "host": [
            platform.system(),
            platform.release(),
            platform.machine(),
            os.cpu_count(),
        ],
        "config": digest(pair.config(base, "orch")),
        "settings": spec["settings"],
        "prices": PRICES[spec["model"]],
        "cap": CAP,
        "limits": list(LIMITS),
        "max_requests": len(order()) * LIMITS[0],
        "seconds": 90,
        "wall": WALL,
        "cases": {
            c: {
                "prompt": prompt(c),
                "args": SOURCE[c],
                "codes": CODES[c],
                "files": {n: digest(t) for n, t in fixture(c).items()},
            }
            for c in CASES
        },
        "order": order(),
        "scripts": {
            **spec["scripts"],
            **{
                name: sha(HERE / name)
                for name in (
                    "command_routine.py",
                    "routine_panel.py",
                    "command_defaults.py",
                    "command_pair_review.py",
                )
            },
        },
    }


def attempt(p, case, arm, config, tools, port, key):
    state, logs = p / "meter", p / "turn-1"
    state.mkdir(parents=True)
    logs.mkdir()
    msg = prompt(case)
    (logs / "prompt.txt").write_text(msg)
    with tempfile.TemporaryDirectory() as temp:
        home, root, tmp = [Path(temp).resolve() / x for x in ("home", "ws", "tmp")]
        for x in (home, root, tmp):
            x.mkdir()
        materialize(root, case)
        save(p / "initial.json", snapshot(root)[0])
        with driver.Meter(
            0,
            key,
            driver.MODEL,
            state / "turn-1.jsonl",
            p.parent / "ledger.jsonl",
            CAP,
            LIMITS,
            [msg],
            connect_port=port,
        ) as server:
            server.RequestHandlerClass = driver.Trace
            server.root, server.client = root, arm
            load = os.getloadavg()[0]
            start = time.monotonic_ns()
            try:
                rc = driver.run_client(
                    server,
                    arm,
                    tools,
                    home,
                    root,
                    tmp,
                    config,
                    msg,
                    logs,
                    check=False,
                    steps=driver.native_steps(arm, LIMITS[0]),
                    session_id=str(uuid.uuid4()),
                ).returncode
            except subprocess.TimeoutExpired:
                rc = "timeout"
            elapsed = round((time.monotonic_ns() - start) / 1e6)
        final = snapshot(root)[0]
        save(p / "final.json", final)
        save(p / "result.json", {"exit": rc, "ms": elapsed, "load": load})
        if "sha256" in final.get("run.log", {}):
            (p / "run.log").write_bytes(driver.regular_file(root / "run.log"))
        driver.archive_sessions(root, logs)
        driver.record_session(state, arm, home, root, [msg], digest(str(root)))


def main(base, builds, out, pin=None):
    spec = registration(base, builds)
    opts = read(base / "settings.json")
    tools = {k: Path(v) for k, v in opts["tools"].items()}
    path = out / "plan.json"
    if pin is None:
        spec["controls"] = qualify(tools)
        out.mkdir()
        save(path, spec)
        print(sha(path))
        return
    fixed = read(path)
    fixed.pop("controls")
    assert (
        sha(path) == pin
        and json.loads(json.dumps(spec)) == fixed
        and list(out.iterdir()) == [path]
    )
    port = opts["connect_port"]
    check_upstream(port)
    key = provider_key()
    config = out / "base.yaml"
    config.write_text(pair.config(base, "orch"))
    paid, spent, seen = [], 0, set()
    start = time.monotonic()
    for case, rep, arm in order():
        assert (
            time.monotonic() - start < WALL - 90
            and spent + reservation(driver.MODEL, LIMITS[1]) <= CAP
            and sha(config) == spec["config"]
        )
        client = "orch" if arm in ARMS[:2] else arm
        selected = {**tools, "orch": builds / arm} if client == "orch" else tools
        assert sha(selected[client]) == spec["clients"][arm]
        folder = out / f"{case}-{rep}-{arm}"
        attempt(folder, case, client, config, selected, port, key)
        usage = tally(folder / "meter", 1, driver.MODEL, seen)
        paid.extend(
            r
            for r in calls_in_order(folder / "meter/turn-1.jsonl")
            if "reserved_usd" in r
        )
        spent = ledger_check(read_lines(out / "ledger.jsonl"), paid, CAP)
        print(
            folder.name,
            read(folder / "result.json")["ms"],
            usage["observed"]["requests"],
            round(spent, 6),
            flush=True,
        )
        if usage["issues"]:
            raise ValueError("incomplete accounting")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    main(*(Path(v).resolve() for v in sys.argv[1:4]), *sys.argv[4:])
