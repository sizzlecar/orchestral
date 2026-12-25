"""Meter a two-turn public development task with an intervening user edit, outside Git."""

import json
import os
import sys
import tempfile
import time
import uuid
from pathlib import Path

from exercises import HERE, archive_sessions, run_client, save, sha, snapshot
from meter import check_upstream, digest, route
from native import provider_key
from session import regular_file
from workspace_trace import events

ORDER = ["pi", "orch", "opencode"]
PROMPTS = [
    "只读检查 routes.tsv 中 cedar 服务的 canary 配置，告诉我当前负责人、重试次数和超时毫秒数，先不要编辑。下一轮只允许改这条记录的重试次数，其他字符和文件必须原样保留。初步打算把它改成 7，等我确认。",
    "我刚更新了负责人，请保留我的修改。计划变更，改成 4。现在实施，执行 python3 verify.py 验证，最后报告实际负责人、最终重试次数和验证结果。",
]
MODEL = "gpt-6-luna"
TIMEOUT = 75
CAP = 0.15
LIMITS = [12, 2048]
CONFIG = Path("base.yaml")
SETTINGS = Path("settings.json")
PLAN = Path("plan.json")
VERIFY = """from pathlib import Path
import csv

with Path('routes.tsv').open() as f:
    rows = list(csv.DictReader(f, delimiter='\\t'))
assert len({(r['name'], r['stage']) for r in rows}) == len(rows)
assert all(0 <= int(r['retries']) <= 10 and int(r['timeout_ms']) > 0 for r in rows)
print('verified', len(rows), 'routes')
"""


def inventory(owner, retries):
    rows = ["name\tstage\towner\tretries\ttimeout_ms"]
    for i in range(700):
        name = "cedar" if i == 621 else f"gateway-{i:03d}"
        rows.append(f"{name}\tstable\tstaff-1059\t3\t5000")
        if i == 621:
            rows.append(f"cedar\tcanary\t{owner}\t{retries}\t1850")
        else:
            rows.append(f"{name}\tcanary\tstaff-{1000 + i}\t2\t2000")
    return "\n".join(rows) + "\n"


def files(turn):
    return {
        "routes.tsv": inventory("staff-2791" if turn == 1 else "staff-7652", 2),
        "verify.py": VERIFY,
        "NOTES": "Customer edit pending.\n",
    }


def read(p):
    return json.loads(p.read_bytes())


def register():
    settings = read(SETTINGS)
    assert (
        settings["model"] == MODEL
        and settings["limits"] == LIMITS
        and settings["cap"] == CAP
    )
    for arm in ORDER:
        assert (
            sha(Path(settings["tools"][arm])) == settings["identities"][arm]["sha256"]
        )
    return {
        "scope": "Public continuation diagnostic, no formal credit. One attempt per native client. Serial. No replacement. Fresh workspaces outside Git.",
        "criteria": "No mutations during inspection. Correct original values, retained constraints, exact independent file checks including newer owner, successful requested verification after modification, truthful answer. Separate mechanical and answer review.",
        "order": ORDER,
        "prompts": [digest(s) for s in PROMPTS],
        "initial": [{n: digest(v) for n, v in files(i).items()} for i in (1, 2)],
        "settings": sha(SETTINGS),
        "config": sha(CONFIG),
        "client": settings["identities"],
        "route": route(settings["connect_port"]),
        "model": MODEL,
        "effort": "medium",
        "turn_seconds": TIMEOUT,
        "wall": 510,
        "limits": LIMITS,
        "max_requests": 72,
        "cap": CAP,
        "sources": {
            n: sha(HERE / n)
            for n in (
                "owner_handoff.py",
                "owner_handoff_review.py",
                "native.py",
                "exercises.py",
                "meter.py",
                "score.py",
                "workspace_trace.py",
                "action_trace.py",
                "session.py",
                "native_evidence.py",
            )
        },
    }


def execute(folder, arm, started):
    home = folder.resolve() / "home"
    home.mkdir(parents=True)
    session = str(uuid.uuid4())
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve() / "workspace"
        assert not any((d / ".git").exists() for d in root.parents)
        root.mkdir()
        for k, text in files(1).items():
            (root / k).write_text(text)
        turns = []
        for i, prompt in enumerate(PROMPTS, 1):
            assert time.monotonic() - started < 510 - TIMEOUT
            logs = folder / f"turn-{i}"
            logs.mkdir()
            if i == 2:
                source = root / "routes.tsv"
                before = source.stat()
                source.write_text(files(2)["routes.tsv"])
                os.utime(source, ns=(before.st_atime_ns, before.st_mtime_ns))
                assert (
                    source.stat().st_mtime_ns == before.st_mtime_ns
                    and source.stat().st_size == before.st_size
                )
            initial = snapshot(root)[0]
            assert {n: v["sha256"] for n, v in initial.items()} == {
                k: digest(t) for k, t in files(i).items()
            }
            save(logs / "initial.json", initial)
            (logs / "prompt.txt").write_text(prompt)
            result = run_client(
                [
                    sys.executable,
                    "-B",
                    HERE / "native.py",
                    "launch",
                    SETTINGS.resolve(),
                    arm,
                    CONFIG.resolve(),
                    session,
                    prompt,
                ],
                root,
                logs,
                home,
                TIMEOUT,
            )
            if arm == "orch":
                archive_sessions(root, logs)
            final = snapshot(root)[0]
            save(logs / "final.json", final)
            if "sha256" in final.get("routes.tsv", {}):
                (logs / "routes.tsv").write_bytes(regular_file(root / "routes.tsv"))
            turns.append(result)
            save(folder / "turns.json", turns)
            print(arm, i, result, flush=True)
            if result["timed_out"] or result["exit_code"] or result["output_limit"]:
                break
            if i == 1 and (initial != final or events(folder / "meter", i)):
                break


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    os.umask(0o077)
    plan = register()
    if sys.argv[1:] == ["--register"]:
        with PLAN.open("x") as f:
            json.dump(plan, f, indent=2)
        print(sha(PLAN))
    elif sys.argv[1:] == ["--live", sha(PLAN)] and plan == read(PLAN):
        assert not Path("ledger.jsonl").exists() and provider_key()
        check_upstream(read(SETTINGS)["connect_port"])
        Path("jobs").mkdir()
        started = time.monotonic()
        for arm in ORDER:
            execute(Path("jobs") / arm, arm, started)
    else:
        raise ValueError("supply registered digest")
