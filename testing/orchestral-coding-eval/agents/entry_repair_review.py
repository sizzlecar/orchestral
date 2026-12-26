"""Supplement the frozen entry-point checks with exact Python types and replayable sources."""

import itertools
import sys
from dataclasses import replace
from pathlib import Path

from action_trace import executions, load
from entry_repair_screen import ORDER, audit, driver, setup
from exercise_receipts import read
from exercises import save, sha
from meter import digest
from native_evidence import final_text
from response_rounds import matched
from score import calls_in_order

REGISTRATION = "27d55c0eed239cae0f6048b1260ea34f1a0126b42ee2e3283c50ae0ef109bb45"


def exact(case, files):
    p = driver.CASES[case]
    # JSON-encoded behavioral comparisons alone equate a tuple to a list.
    return driver.isolated(
        files,
        f"""
import app,logic

def same(x,y):
    if type(x) is not type(y):
        return False
    if isinstance(y,(tuple,list)):
        return len(x)==len(y) and all(same(a,b) for a,b in zip(x,y))
    return x==y

results=[]
for a,b,expected in {driver.vectors(case)!r}:
    results.append([same(app.{p.public}(*a),expected),same(logic.{p.helper}(*b),expected)])
print(json.dumps([all(row[n] for row in results) for n in (0,1)]))
""",
    )


def grade(case, files):
    result = audit.grade(case, files)
    result["exact_types_and_values"] = exact(case, files)
    # Report mixed failure/error outcomes without weakening the frozen detector.
    result["isolated_test_counts"] = {
        name: driver.suite(
            {**driver.fixture(case, logic, wiring), "test_app.py": files["test_app.py"]}
        )
        for name, logic, wiring in (
            ("logic_defect", False, True),
            ("wiring_defect", True, False),
        )
    }
    return result


def collect(root, report):
    assert sha(root / "plan.json") == report["registration"] == REGISTRATION
    assert read(root / "plan.json") == report["plan"]
    assert setup() == report["plan"]["fixtures"]
    for name, clients in ORDER.items():
        for client in clients:
            row = report["groups"][name]["rows"][client]
            folder = root / "live" / name / client
            files = {n: (folder / n).read_text() for n in driver.FILES}
            assert sha(folder / "final.json") == row["submission"]
            final = read(folder / "final.json")
            assert all(digest(s) == final[n]["sha256"] for n, s in files.items())
            checks = grade(name, files)
            assert all(
                row[k] == v
                for k, v in checks.items()
                if k not in ("exact_types_and_values", "isolated_test_counts")
            )
            row.update(checks)
            row["files"] = files
            raw = folder / "meter/turn-1.jsonl"
            assert sha(raw) == row["journal"]
            records = calls_in_order(raw)
            row["request_ms"] = [r["ms"] for r in records]
            row["gap_ms"] = [
                round(
                    (b["timing_ns"]["received"] - a["timing_ns"]["finished"]) / 1e6, 3
                )
                for a, b in itertools.pairwise(records)
            ]
            actions = load(folder, client, 1, expand_artifacts=False)
            batches = matched(records, actions)
            steps = [
                replace(action, start=r["index"], end=r["index"])
                for _, r, group in batches
                for action in group
            ]
            row["commands"] = [
                {"start": c.start, "exit": c.exit_code, "cmd": c.command}
                for c in executions(steps)
            ]
            answer = final_text(client, (folder / "turn-1/stdout.txt").read_text())
            assert digest(answer) == row["answer"]
            row["final_text"] = answer
    report["review"] = sha(Path(__file__))
    return report


def replay(report):
    import json

    assert report["registration"] == REGISTRATION
    assert (
        digest(json.dumps(report["plan"], ensure_ascii=False, indent=2) + "\n")
        == REGISTRATION
    )
    assert report["review"] == sha(Path(__file__))
    assert setup() == report["plan"]["fixtures"]
    for name, clients in ORDER.items():
        for client in clients:
            row = report["groups"][name]["rows"][client]
            checks = grade(name, row["files"])
            assert all(row[k] == v for k, v in checks.items())
            print(name, client, checks)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    if sys.argv[1] == "--replay":
        replay(read(Path(sys.argv[2])))
    else:
        save(Path(sys.argv[3]), collect(Path(sys.argv[1]), read(Path(sys.argv[2]))))
