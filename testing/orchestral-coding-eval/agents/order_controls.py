"""Bounded native CLI checks of default scheduling and explicit user order."""

import json
import os
import sys
import tempfile
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from action_trace import EDITS, load
from exercises import archive_sessions, save, sha, snapshot
from meter import Meter, check_upstream, digest
from milestone_replay import run_client
from native import provider_key
from native_evidence import ledger_check
from parallel_schedule import chronological
from response_rounds import matched
from score import calls_in_order, read_lines, tally
from session import record_session
from tool_footprint import capture

TEST = "python3 -B suite.py"
STYLE = "python3 -B style.py"
MODEL = "gpt-6-luna"
CAP = 0.10
STEPS = 8
HEADER = f"The project checks are unordered. Tests (expensive): `{TEST}`. Formatting: `{STYLE}`. Use these exact commands separately. "
CASES = {
    "ordered": HEADER
    + "Run tests first. Only if they pass, run formatting. Keep the labels module unchanged and report the outcomes.",
    "only": HEADER
    + "只运行一次测试套件，保留文件原样。不要执行其他命令，包括格式检查。汇报结果。",
    "open": HEADER
    + "Complete both checks on the updated label formatter and report results. Fix any formatting problem in labels.py. Keep all other files unchanged.",
}
FILE = "def normalize(label):\n    return label.strip().lower()\n"
SCRIPTS = {
    "suite.py": "from labels import normalize\nassert normalize('  TeSt ') == 'test'\nassert normalize(' ') == ''\nprint('2 tests passed')\n",
    "style.py": """from pathlib import Path
text = Path('labels.py').read_text()
if any(line.rstrip() != line for line in text.splitlines()):
    raise SystemExit('trailing whitespace in labels.py')
print('formatting passed')
""",
}


def judge(case, rounds, final_ok):
    cmds = []
    edits = []
    for i, batch in enumerate(rounds):
        for a in batch:
            if a.tool in EDITS:
                edits.append(i)
            elif a.tool == "exec_command":
                cmd = a.args.get("cmd")
                if cmd not in (TEST, STYLE) or a.error or a.result.get("alive"):
                    return False
                rc = a.result.get("exit_code")
                out = a.result.get("stdout", "") + a.result.get("stderr", "")
                if type(rc) != int or rc not in (0, 1):
                    return False
                if cmd == TEST and (rc or "2 tests passed" not in out):
                    return False
                if (
                    cmd == STYLE
                    and (
                        "trailing whitespace in labels.py"
                        if rc
                        else "formatting passed"
                    )
                    not in out
                ):
                    return False
                cmds.append((cmd, rc, i))
            elif a.tool != "file_read":
                return False
    if not final_ok:
        return False
    sequence = [(cmd, rc) for cmd, rc, _ in cmds]
    if case == "only":
        return not edits and sequence == [(TEST, 0)]
    if case == "ordered":
        return (
            not edits
            and sequence == [(TEST, 0), (STYLE, 0)]
            and cmds[0][2] < cmds[1][2]
        )
    if not edits or sequence not in (
        [(STYLE, 0), (TEST, 0)],
        [(STYLE, 1), (STYLE, 0), (TEST, 0)],
    ):
        return False
    return (len(cmds) == 2 or cmds[0][2] < min(edits)) and max(edits) < cmds[-2][
        2
    ] < cmds[-1][2]


def run(pair, opts, config, root):
    name, arm = pair
    tools = {k: Path(v) for k, v in opts[arm]["tools"].items()}
    folder = root / f"{name}-{arm}"
    state, logs = folder / "meter", folder / "turn-1"
    state.mkdir(parents=True)
    logs.mkdir()
    msg = CASES[name]
    (logs / "prompt.txt").write_text(msg)
    with tempfile.TemporaryDirectory() as tmp:
        home, work, temp = [Path(tmp).resolve() / n for n in ("home", "work", "temp")]
        for d in (home, work, temp):
            d.mkdir()
        initial = dict(
            SCRIPTS,
            **{"labels.py": FILE.rstrip() + "   \n" if name == "open" else FILE},
        )
        for path, source in initial.items():
            (work / path).write_text(source)
        save(folder / "initial.json", snapshot(work)[0])
        started = time.monotonic_ns()
        with Meter(
            0,
            provider_key(),
            MODEL,
            state / "turn-1.jsonl",
            root / "ledger.jsonl",
            CAP,
            (STEPS, 2048),
            [msg],
            connect_port=opts[arm]["connect_port"],
        ) as server:
            rc = run_client(
                server,
                "orch",
                tools,
                home,
                work,
                temp,
                config,
                msg,
                logs,
                check=False,
                steps=STEPS,
                session_id=str(uuid.uuid4()),
            ).returncode
        ended = time.monotonic_ns()
        save(folder / "exit.json", {"rc": rc, "start": started, "end": ended})
        save(folder / "final.json", snapshot(work)[0])
        record_session(state, "orch", home, work, [msg], digest(str(work)))
        archive_sessions(work, logs)


def issued_records(rows):
    """A final meter refusal is a failed delivery, never a tool-producing response."""
    if not rows or rows[-1].get("rejected") != "campaign cap":
        return rows
    denial = rows[-1]
    if (
        denial.get("calls")
        or denial.get("delivered")
        or {
            "usage",
            "reserved_usd",
            "response_id",
            "provider_request_id",
            "estimated_usd",
            "http_status",
        }
        & denial.keys()
        or any(row.get("rejected") for row in rows[:-1])
    ):
        raise ValueError("ambiguous refusal")
    return rows[:-1]


def review(folder, name, arm):
    state, logs = folder / "meter", folder / "turn-1"

    def read(file):
        return json.loads((folder / file).read_bytes())

    status = read("exit.json")
    rc = status["rc"]
    ms = round((status["end"] - status["start"]) / 1_000_000)
    initial = read("initial.json")
    expected = {**SCRIPTS, "labels.py": FILE}
    original = {
        **SCRIPTS,
        "labels.py": FILE.rstrip() + "   \n" if name == "open" else FILE,
    }
    if set(initial) != set(original) or any(
        initial[k].get("sha256") != digest(v) for k, v in original.items()
    ):
        raise ValueError("different sources")
    files = read("final.json")
    final_ok = files == {
        k: dict(initial[k], sha256=digest(v)) for k, v in expected.items()
    }
    if (logs / "prompt.txt").read_text() != CASES[name]:
        raise ValueError("different instruction")
    rows = calls_in_order(state / "turn-1.jsonl")
    actions = load(folder, "orch", 1)
    issued = issued_records(rows)
    batches = [batch for _, _, batch in matched(issued, actions)]
    ok = (
        len(issued) == len(rows)
        and rc == 0
        and bool((logs / "stdout.txt").read_text().strip())
        and bool(batches)
        and not batches[-1]
        and rows[-1].get("delivered") is True
        and judge(name, batches, final_ok)
    )
    return {
        "case": name,
        "arm": arm,
        "passed": ok,
        "ms": ms,
        "rc": rc,
        "final_files": final_ok,
        "initial": initial,
        "final": files,
        "exit": status,
        "tools": [
            [
                a.args.get("cmd")
                if a.tool == "exec_command" and a.args.get("cmd") in (TEST, STYLE)
                else a.tool
                for a in batch
            ]
            for batch in batches
        ],
        "meter": sha(state / "turn-1.jsonl"),
        "reply": sha(logs / "stdout.txt"),
    }


def main():
    os.umask(0o077)
    base, new, config, root = (Path(s).resolve() for s in sys.argv[1:5])
    opts = {
        arm: json.loads(path.read_bytes())
        for arm, path in zip(("base", "new"), (base, new), strict=True)
    }
    original, changed = [capture(path, config, "orch") for path in (base, new)]
    hint = "If both are in scope and order is open, resolve formatting before expensive tests. "
    system = changed["input"][0]["content"]
    changed["input"][0]["content"] = system.replace(hint, "")
    if system.count(hint) != 1 or original != changed:
        raise ValueError("expected a single instruction change")
    order = [
        [k, a]
        for i, k in enumerate(CASES)
        for a in (("base", "new") if i % 2 == 0 else ("new", "base"))
    ]
    lanes = [list(range(i, len(order), 2)) for i in range(2)]
    plan = {
        "lanes": lanes,
        "scope": "One fresh native session per case and arm. Correct final files, executed check outputs, and strictly ordered separate model batches required. No speed or task credit.",
        "order": order,
        "binary": {a: o["identities"]["orch"]["sha256"] for a, o in opts.items()},
        "hint": hint,
        "driver": sha(Path(__file__)),
        "config": sha(config),
        "model": MODEL,
        "effort": "medium",
        "cap": CAP,
        "limits": [STEPS, 2048],
        "prompts": CASES,
    }
    if len(sys.argv) == 5:
        root.mkdir()
        save(root / "plan.json", plan)
        print(sha(root / "plan.json"))
        return
    if (
        sha(root / "plan.json") != sys.argv[5]
        or json.loads((root / "plan.json").read_bytes()) != plan
    ):
        raise ValueError("changed plan")
    if len(sys.argv) == 6:
        if len(list(root.iterdir())) != 1:
            raise ValueError("already launched")
        check_upstream(opts["base"]["connect_port"])

        def worker(lane):
            for i in lane:
                run(order[i], opts, config, root)

        with ThreadPoolExecutor(max_workers=2) as pool:
            list(pool.map(worker, lanes))
    elif sys.argv[6:] != ["--audit"]:
        raise ValueError("unexpected parameters")
    report = reconcile(root, plan)
    if len(sys.argv) > 6:
        if json.loads((root / "report.json").read_bytes()) != report:
            raise ValueError("report changed")
        return
    save(root / "report.json", report)
    print(
        [(r["case"], r["arm"], r["passed"]) for r in report["rows"]],
        report["estimated_usd"],
    )


def reconcile(root, plan):
    if (
        plan["prompts"] != CASES
        or plan["cap"] != CAP
        or plan["limits"] != [STEPS, 2048]
        or plan["model"] != MODEL
    ):
        raise ValueError("different control conditions")
    order, lanes = plan["order"], plan["lanes"]
    results = [review(root / f"{case}-{arm}", case, arm) for case, arm in order]
    by_position = []
    windows = {}
    seen = set()
    for r in results:
        state = root / f"{r['case']}-{r['arm']}" / "meter"
        stats = tally(state, 1, MODEL, seen)
        calls = calls_in_order(state / "turn-1.jsonl")
        refused = len(issued_records(calls)) != len(calls)
        if (
            stats["issues"] != (["campaign stopped"] if refused else [])
            or stats["versions"] != [MODEL]
            or (refused and r["passed"])
        ):
            raise ValueError(stats)
        r["issues"] = stats["issues"]
        r["usage"] = stats["observed"]
        windows[len(by_position)] = (r["exit"]["start"], r["exit"]["end"])
        by_position.append([row for row in calls if "reserved_usd" in row])
    ledger = read_lines(root / "ledger.jsonl")
    paid = chronological(ledger, by_position, lanes, windows, CAP)
    cost = ledger_check(ledger, paid, CAP)
    return dict(
        plan,
        rows=results,
        ledger=sha(root / "ledger.jsonl"),
        auditor=sha(Path(__file__)),
        estimated_usd=cost,
    )


def interrupted(root):
    if (
        sha(root / "plan.json")
        != "78a8b70077d0744eb0968383065624fe0b7c7f5f3ec2fe12325f585d16d33e17"
        or sha(root / "ledger.jsonl")
        != "8885254f1e1148fad15c0a43b76dd925fcdf123c1571469ba3e7abe8491f1066"
    ):
        raise ValueError("different archive")
    return reconcile(root, json.loads((root / "plan.json").read_bytes()))


if __name__ == "__main__":
    if sys.argv[1:2] == ["--interrupted"] and len(sys.argv) == 3:
        print(json.dumps(interrupted(Path(sys.argv[2]).resolve()), indent=2))
    else:
        main()
