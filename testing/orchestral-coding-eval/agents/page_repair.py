"""Two paired diagnostic repairs with natural tool choices and a shared ledger."""

import os
import sys
import time
from pathlib import Path

import preview_repair as task
import preview_review as audit
from exercises import save, sha
from meter import digest
from native_evidence import ledger_check
from score import read_lines

ORDER = {"original": ["prior", "candidate"], "long_cleanup": ["candidate", "prior"]}
TEST = task.FILES["test_app.py"]


def prepare(case):
    task.FILES["test_app.py"] = (
        TEST if case == "original" else TEST.replace("range(5):", "range(100):")
    )
    task.preflight()
    return {n: digest(v) for n, v in task.FILES.items()}


def plan():
    return {
        "scope": "Two paired development probes. Natural choices. No stage credit, replacements or speed ranking.",
        "order": ORDER,
        "clients": {k: sha(Path(k)) for k in ORDER["original"]},
        "fixtures": {case: prepare(case) for case in ORDER},
        "prompt": digest(task.PROMPT),
        "model": task.MODEL,
        "effort": "medium",
        "config": sha(task.CONFIG),
        "settings": sha(Path("settings.json")),
        "limits": list(task.LIMITS),
        "cap_per_pair_usd": task.CAP,
        "wall_seconds": 420,
        "sources": {
            n: sha(Path(__file__).with_name(n))
            for n in (
                "page_repair.py",
                "preview_repair.py",
                "preview_review.py",
                "native.py",
                "meter.py",
                "milestone_replay.py",
                "native_evidence.py",
                "response_rounds.py",
                "score.py",
                "action_trace.py",
                "session.py",
                "interface_repairs.py",
            )
        },
        "criteria": "Both candidates must pass independent checks, report failure ID, explain cause and final result, keep protected files, demonstrate failing then passing check, deliver within budget. Report repeated pages, requests and time even if no difference.",
    }


def main():
    if not __debug__:
        raise RuntimeError("enable assertions")
    os.umask(0o077)
    path = Path("page-plan.json")
    registration = plan()
    if sys.argv[1:] == ["--register"] and not path.exists():
        save(path, registration)
        print(sha(path))
        return
    if (
        len(sys.argv) != 3
        or sys.argv[2] != sha(path)
        or registration != task.read(path)
    ):
        raise ValueError("check registration")
    root = Path.cwd()
    if sys.argv[1] == "--live":
        settings = task.read(Path("settings.json"))
        tools = {k: Path(v) for k, v in settings["tools"].items()}
        port = settings["connect_port"]
        task.check_upstream(port)
        key = task.provider_key()
        start = time.monotonic()
        for case, order in ORDER.items():
            prepare(case)
            (root / case).mkdir()
            os.chdir(root / case)
            for arm in order:
                if time.monotonic() - start > registration["wall_seconds"] - 90:
                    raise TimeoutError(case)
                Path(arm).symlink_to(root / arm)
                task.trial(arm, tools, port, key)
        return
    assert sys.argv[1] == "--audit"
    seen = set()
    cases = {}
    for case, order in ORDER.items():
        prepare(case)
        live = root / case / "live"
        assert {p.name for p in live.iterdir()} == set(order) | {"ledger.jsonl"}
        rows = {}
        calls = []
        for arm in order:
            rows[arm], batch = audit.review(live / arm, arm, seen)
            calls.extend(batch)
        cases[case] = {
            "rows": rows,
            "requests": len(calls),
            "usd": ledger_check(read_lines(live / "ledger.jsonl"), calls, task.CAP),
        }
    save(
        Path("page-report.json"),
        {"registration": sha(path), "plan": registration, "cases": cases},
    )


if __name__ == "__main__":
    main()
