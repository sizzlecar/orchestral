"""Independent per-turn behavior and test sensitivity in a single D20 rotation."""

import argparse
import hashlib
import re
import subprocess
import tempfile
from pathlib import Path

import rust_checks
from action_trace import executions, load
from diagnosis_sensitivity import clean_root
from exercise_receipts import delivered, read
from exercise_stage import reconcile
from exercises import HERE, practice, save, sha, snapshot
from extended_review import session_proof, verify_turn
from multi_turn_checks import overlay, validate_paths, warm
from native_evidence import final_text
from report_sensitivity import ORACLE, outcomes, verify_run
from score import calls_in_order, check_turn, tally
from workspace_trace import events

REG = "0a790e36a6482009a153912a98fcb5977b6f9020fb67300729bbb431245b5b1a"
TASK = practice.TASKS["D20"]
REPORT = rust_checks.PACKAGE / "src/report.rs"


def timeout_fault(text):
    code, sep, tests = text.partition("#[cfg(test)]")
    # Only instrument a unique successful timing filter, never the overall pass count.
    candidates = list(
        re.finditer(r'(\w+)\.status == "passed"\s*&&\s*!\1\.turns\.is_empty\(\)', code)
    )
    if not sep or len(candidates) != 1:
        raise ValueError("manual review needed for this filter")
    match = candidates[0]
    a = match[1]
    faulty = f'({match[0]}) || ({a}.status == "timeout" && {a}.verification.as_ref().is_some_and(|v| v.passed) && !{a}.turns.is_empty())'
    return code[: match.start()] + faulty + code[match.end() :] + sep + tests


def measure(calls):
    windows = sorted((r["timing_ns"]["upstream"], r["timing_ns"]["eof"]) for r in calls)
    end = elapsed = 0
    for start, stop in windows:
        assert 0 <= start <= stop
        elapsed += max(0, stop - max(end, start))
        end = max(end, stop)
    return round(elapsed / 1e6)


def observed(folder, arm, i):
    commands = executions(load(folder, arm, i))
    count = re.compile(r"test result: ok\. (\d+) passed; 0 failed;")
    turn = folder / f"turn-{i}"
    docs = {}
    for file, v in read(turn / "delta.json").items():
        if file.endswith(".md"):
            doc = turn / "files" / file
            assert sha(doc) == v["sha256"]
            docs[file] = [
                field
                for field in ("successful_wall_time", "p50_ms", "p95_ms", "count")
                if field in doc.read_text()
            ]
    reply = final_text(arm, (turn / "stdout.txt").read_text())
    return {
        "reply_sha256": hashlib.sha256(reply.encode()).hexdigest(),
        "documents": docs,
        "test_commands": [
            {
                "exit": c.exit_code,
                "nonempty_pass_counts": [
                    int(n) for n in count.findall(c.stdout + "\n" + c.stderr) if int(n)
                ],
            }
            for c in commands
            if "cargo test" in c.command
        ],
        "format_exit": [c.exit_code for c in commands if "cargo fmt" in c.command],
    }


def review(root):
    reg = root / "registration.json"
    assert sha(reg) == REG
    plan = read(reg)
    live = root / "live"
    actual = read(live / "plan.json")
    campaign = actual["campaign"]
    assert actual["order"] == plan["order"] and actual["limits"] == {
        "D20": plan["limits"]
    }
    assert plan["clients"] == campaign["clients"] and plan["model"] == campaign["model"]
    assert plan["cap"] == campaign["usd_cap"] and plan["wall"] == campaign["seconds"]
    assert plan["settings"] == sha(root / "settings.json") == campaign["settings"]["32"]
    assert sha(live / "config-32.yaml") == campaign["config"]["32"]
    assert sha(root / "ledger.jsonl") == sha(live / "ledger.jsonl")
    assert actual["driver"] == plan["sources"]["exercises.py"]
    assert campaign["guard"] == plan["sources"]["exercise_stage.py"]
    assert campaign["native_step_limits"] == {
        "32": {"orch": 32, "pi": None, "opencode": 32}
    }
    assert campaign["max_requests"] == 288 and actual["holdout"] is None
    assert actual["tasks"] == plan["sources"]["../practice/tasks.json"]
    assert not (live / "stop.json").exists()
    for k, v in plan["sources"].items():
        assert sha(HERE / k) == v
    seen, sessions, rows, attempts = set(), set(), [], {}
    for name, n, arm in plan["order"]:
        folder = live / f"{name}-{n}-{arm}"
        result = read(folder / "result.json")
        assert result["task"] == name and result["client"] == arm
        count = len(result["turns"])
        meter = folder / "meter"
        manifest = read(meter / "manifest.json")
        assert manifest["binary"] == plan["clients"][arm]
        assert (
            manifest["reasoning"] == plan["effort"]
            and manifest["limits"] == plan["limits"][1:]
        )
        usage = tally(meter, count, plan["model"], seen)
        assert not usage["issues"]
        receipts = session_proof(folder, TASK, result, sessions)
        turns = []
        for i, t in enumerate(result["turns"], 1):
            calls = calls_in_order(meter / f"turn-{i}.jsonl")
            paid = check_turn(
                read(meter / f"turn-{i}.cleanup"),
                calls,
                events(meter, i),
                plan["limits"],
                plan["model"],
            )
            assert len(paid) == len(calls)
            rows.extend(paid)
            path = folder / f"turn-{i}"
            turns.append(
                {
                    "session": receipts[i - 1],
                    "compactions": read(meter / f"turn-{i}.session")["compactions"],
                    "observed": observed(folder, arm, i),
                    "ms": t["elapsed_ms"],
                    "requests": len(calls),
                    "provider_ms": measure(paid),
                    "actions": [r["calls"] for r in paid],
                    "meter": sha(meter / f"turn-{i}.jsonl"),
                    "answer": sha(path / "stdout.txt"),
                    "delta": sha(path / "delta.json"),
                    "files": sorted(read(path / "delta.json")),
                }
            )
        attempts[arm] = {
            "delivered": delivered(folder, TASK, result),
            "turns": turns,
            "usage": usage,
            "manifest": sha(meter / "manifest.json"),
        }
    total = reconcile(live / "ledger.jsonl", rows, plan["cap"])
    assert abs(sum(t["usage"]["usd"] for t in attempts.values()) - total) < 1e-8
    return {
        "scope": "One published task. Real model, isolated workspaces, native continuation, offline report probes. No stage credit or ranking.",
        "registration": plan,
        "driver": sha(Path(__file__)),
        "helpers": {
            name: sha(HERE / name)
            for name in (
                "rust_checks.py",
                "checks/report.rs",
                "report_cases.py",
                "extended_review.py",
                "multi_turn_checks.py",
                "score.py",
                "action_trace.py",
                "exercise_receipts.py",
                "native_evidence.py",
            )
        },
        "ledger": sha(root / "ledger.jsonl"),
        "usd": total,
        "attempts": attempts,
    }


def run_check(template, initial, attempt, i, output, mutate):
    turn = attempt / f"turn-{i}"
    validate_paths(read(turn / "delta.json"))
    assert read(attempt / "initial.json") == initial
    # One disposable clone at a time. No compiled candidate or writable state is reused.
    with clean_root(template) as root:
        subprocess.run(["/bin/cp", "-pcR", template, root], check=True, timeout=90)
        assert snapshot(root)[0] == initial
        overlay(root, turn)
        file = root / REPORT
        if mutate:
            file.write_text(timeout_fault(file.read_text()))
        source = sha(file)
        output.mkdir()
        result = rust_checks.inspect(root, "D20", i, output)
        log = output / "cargo.log"
        assert f"Compiling {rust_checks.PACKAGE.name} v" in log.read_text()
        save(
            output / "receipt.json",
            dict(
                **result,
                turn=i,
                source=source,
                delta=sha(turn / "delta.json"),
                log=sha(log),
            ),
        )
        return result["verified"]


def check(folder, i, turn, output, mutate):
    evidence = read(output / "receipt.json")
    text = (output / "cargo.log").read_text()
    assert evidence["log"] == sha(output / "cargo.log")
    assert evidence["delta"] == turn["delta"]
    original = folder / f"turn-{i}" / "files" / REPORT

    assert (
        sha(original)
        == read(folder / f"turn-{i}" / "delta.json")[str(REPORT)]["sha256"]
    )
    code = (
        timeout_fault(original.read_text()).encode()
        if mutate
        else original.read_bytes()
    )
    assert evidence["source"] == hashlib.sha256(code).hexdigest()
    good = verify_turn("D20", i, evidence, output)
    trial = {
        "verified": good,
        "log": evidence["log"],
        "samples": evidence["samples"],
        "passed": evidence["passed"],
        "source": evidence["source"],
    }
    cases = set(outcomes(text))
    if mutate:
        normal = output.with_name(output.name.removesuffix("-timeout"))
        expected = set(outcomes((normal / "cargo.log").read_text()))
        assert ORACLE in cases
        trial["detected_by"] = verify_run(evidence["exit"], text, expected, "timeout")
    elif good:
        trial["added"] = sorted(cases - rust_checks.EXPECTED - {ORACLE})
    return trial


def probe(root, results, run):
    report = review(root)
    with tempfile.TemporaryDirectory() as temp:
        template = Path(temp).resolve() / "template"
        if run:
            results.mkdir()
            initial = warm(TASK, template)
        for arm, row in report["attempts"].items():
            folder = root / "live" / f"D20-1-{arm}"
            for i, turn in enumerate(row["turns"], 1):
                for mutate in (False, True):
                    if mutate and (i == 1 or not turn["original"]["verified"]):
                        continue
                    output = results / (f"{arm}-{i}" + ("-timeout" if mutate else ""))
                    if run:
                        print(output.name, flush=True)
                        run_check(template, initial, folder, i, output, mutate)
                    turn["timeout" if mutate else "original"] = check(
                        folder, i, turn, output, mutate
                    )
    return report


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("source", type=Path)
    p.add_argument("logs", type=Path)
    p.add_argument("output", type=Path)
    p.add_argument("--run", action="store_true")
    args = p.parse_args()
    save(args.output, probe(args.source.resolve(), args.logs.resolve(), args.run))
