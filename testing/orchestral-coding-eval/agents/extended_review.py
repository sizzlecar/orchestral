"""Check D17-D20 independent receipts against the original schedule and session evidence."""

import argparse
import hashlib
import json
import re
from collections import Counter, defaultdict
from pathlib import Path

import long_checks
import long_progress
import multi_turn_checks
import rust_checks
import submitted_tests
from action_trace import load
from exercise_receipts import delivered, read
from exercises import practice, save, sha
from meter import digest
from practice_review import delta
from public_replay import schedule
from report_cases import reports
from score import calls_in_order
from workspace_trace import events

# The original D19/20 collection predates the macOS launcher barrier.
ARCHIVED_PAIR = (
    "9fbdc2fe49f3e9763c8210d570587bdd7cd0c606369cd193aaac39d80e002c4d",
    "a3da48ec13a8a945276ec97834806c1dbfa1753a0126b1097d2e982d08da7e86",
)


def session_proof(attempt, task, result, sessions):
    prompts = []
    identity = None
    receipts = []
    for i, turn in enumerate(result["turns"], 1):
        path = attempt / "meter" / f"turn-{i}.session"
        proof = read(path)
        prompts.append(digest(practice.prompt(task, i)))
        identity = identity or proof["session"]
        changes = delta(attempt / f"turn-{i}")
        if (
            not identity
            or identity in sessions
            or proof["session"] != identity
            or proof["prompts"] != prompts
            or turn["violations"]
            or "LOCAL_NOTES.txt" in changes
            or any(e["path"] == "LOCAL_NOTES.txt" for e in events(path.parent, i))
        ):
            raise ValueError("unverified history or protected edit")
        receipts.append(sha(path))
    if not receipts:
        raise ValueError("empty trial")
    sessions.add(identity)
    return receipts


def bound_checks(directory, receipt, name, key):
    path = directory / "checks.json"
    evidence = read(path)
    files = {p.name: sha(p) for p in directory.glob("*.log")}
    if (
        sha(path) != receipt
        or evidence["task"] != name
        or evidence["delta"] != key
        or files != evidence["logs"]
        or not files
    ):
        raise ValueError("unconfirmed probe or logs")
    return evidence


def verify_turn(name, i, evidence, directory):
    extra = []
    if name == "D20":
        cases = list(reports(i))
        text = (rust_checks.HERE / "checks/report.rs").read_text()
        source = text.replace("__TEST_INPUT__", json.dumps(cases))
        extra = re.findall(r"^fn (independent_[a-z_]+)\(", source, re.MULTILINE)
        if (
            len(extra) != 1
            or evidence["samples"] != [case["sample"] for case in cases]
            or evidence["check"] != hashlib.sha256(source.encode()).hexdigest()
        ):
            raise ValueError("different report assertion")
    cargo = rust_checks.test_results(
        evidence["exit"], (directory / "cargo.log").read_text(), extra
    )
    complete = cargo.pop("verified")
    if any(evidence[k] != v for k, v in cargo.items()) or evidence["turn"] != i:
        raise ValueError("different cargo result")
    if name == "D19" and not cargo["exit"]:
        checks = evidence["list_checks"]
        if len(checks) != (4 if i == 1 else 9) or any(
            type(c) is not bool for c in checks
        ):
            raise ValueError("incomplete list evidence")
        complete &= all(checks)
    if complete is not evidence["verified"]:
        raise ValueError("inconsistent probe result")
    return complete


def multi(name, folder, attempt, result, row, normal, driver):
    turns = row["turns"]
    if len(turns) != len(result["turns"]):
        raise ValueError("missing archived turn")
    for i, t in enumerate(turns, 1):
        directory = folder / f"{attempt.name}-{i}"
        evidence = bound_checks(
            directory, t["receipt"], name, sha(attempt / f"turn-{i}" / "delta.json")
        )
        if (driver, evidence["driver"]) not in (
            ARCHIVED_PAIR,
            (sha(Path(multi_turn_checks.__file__)), sha(Path(rust_checks.__file__))),
        ) or verify_turn(name, i, evidence, directory) is not t["verified"]:
            raise ValueError("different multi-turn probe")
    obs = multi_turn_checks.observations(
        len(practice.TASKS[name]["turns"]), turns, normal
    )
    if any(row[k] != v for k, v in obs.items()):
        raise ValueError("changed delivery evidence")
    return {"turns": turns, **obs}


def test_outcomes(directory, key, attempt, name, receipts):
    path = directory / key / "tests.json"
    row = read(path)
    targets = submitted_tests.targets(name, read(attempt / "turn-1/delta.json"))
    if (
        receipts[key] != sha(path)
        or row["delta"] != key
        or row["result"] != sha(attempt / "result.json")
        or row["driver"] != sha(Path(submitted_tests.__file__))
        or row["tests"].keys() != targets.keys()
    ):
        raise ValueError("changed test selection or submission")
    observations = {}
    for label, check in row["tests"].items():
        log = path.parent / (label + ".log")
        names = re.findall(r"^test (\S+) \.\.\. ok$", log.read_text(), re.MULTILINE)
        totals = re.findall(
            r"^test result: ok\. (\d+) passed; 0 failed; (\d+) ignored;",
            log.read_text(),
            re.MULTILINE,
        )
        complete = bool(
            check["exit"] == 0
            and names
            and totals
            and sum(int(n) for n, _ in totals) == len(names)
            and all(int(n) == 0 for _, n in totals)
        )
        if (
            check["log"] != sha(log)
            or names != check["passed_names"]
            or complete is not check["complete"]
        ):
            raise ValueError("unconfirmed submitted test result")
        observations[label] = {"passed": len(names), "complete": complete}
        if name == "D17":
            observations[label]["original_tests_present"] = all(
                names.count(k) == 1 for k in rust_checks.EXPECTED
            )
    return {"receipt": receipts[key], "results": observations}


def extended(name, folder, attempt, row, normal, schemas, tests, receipts):
    key = sha(attempt / "turn-1/delta.json")
    e = bound_checks(folder / key, row["receipt"], name, key)
    if (
        row["delta"] != key
        or row["checks"] != e["checks"]
        or e["schema"] != schemas[key]
        or e["driver"] != sha(Path(long_checks.DRIVERS[name].__file__))
    ):
        raise ValueError("CLI mapping mismatch")
    log = calls_in_order(attempt / "meter/turn-1.jsonl")
    client = read(attempt / "result.json")["client"]
    trace = load(attempt, client, 1)
    progress = long_progress.assess(attempt, log, trace, normal)
    changes = long_progress.snapshots(log, trace, interrupted=not normal)
    # Report changed files at the actual count or either side of a batch.
    # File presence alone does not demonstrate a working feature.
    progress["changed_files"] = {
        k: len(changes[int(k)]) for k in progress["delta_sha256"]
    }
    return {
        "checks": e["checks"],
        "receipt": row["receipt"],
        "submitted_tests": test_outcomes(tests, key, attempt, name, receipts),
        "milestones": progress,
    }


def review(
    root,
    registration,
    continuation,
    collection,
    folder,
    name,
    *,
    tests=None,
    mapping=None,
    reference=None,
):
    source = folder / "observations.json"
    observed = read(source)
    collected = read(collection)
    group = {tuple(r["order"]): r for r in collected["rows"] if r["order"][0] == name}
    selected = schedule(root, registration, continuation, name)
    raw = observed["rows"]
    index = {row["result"]: row for row in raw}
    if (
        len(raw) != len(index)
        or len(index) != len(group)
        or len(group) != 15
        or observed["registration"] != sha(registration)
        or observed["continuation"] != sha(continuation)
        or collected["registration"] != sha(registration)
        or collected["continuation"] != sha(continuation)
    ):
        raise ValueError("wrong campaign or incomplete observations")
    is_long = name in long_checks.DRIVERS
    sources = {
        "collection": sha(collection),
        "observations": sha(source),
        "review": sha(Path(__file__)),
        "driver": observed["driver"],
    }
    if is_long:
        if (
            not mapping
            or not tests
            or observed["mapping"] != sha(mapping)
            or observed["driver"] != sha(Path(long_checks.__file__))
            or observed["task"] != name
        ):
            raise ValueError("different long-task registration")
        schemas = read(mapping)
        long_checks.bindings(name, selected, schemas)
        receipts = read(tests / "receipts.json")
        if schemas.keys() != receipts.keys():
            raise ValueError("missing submission tests")
        sources.update(
            mapping=sha(mapping),
            tests=sha(tests / "receipts.json"),
            milestones=sha(Path(long_progress.__file__)),
        )
        if name == "D18":
            if not reference or observed["reference"] != sha(reference):
                raise ValueError("different reference")
            sources["reference"] = sha(reference)
    sessions = set()
    counts = defaultdict(Counter)
    output = []
    for order, attempt, result in selected:
        key = sha(attempt / "result.json")
        row = index[key]
        original = group[tuple(order)]
        task = practice.TASKS[name]
        normal = bool(delivered(attempt, task, result))
        if (
            original["result"] != key
            or row["delivered"] is not normal
            or original["delivered"] is not normal
            or original["turns"] != len(result["turns"])
            or (not is_long and row["order"] != order)
        ):
            raise ValueError("inconsistent observation identity or delivery")
        proof = session_proof(attempt, task, result, sessions)
        if is_long:
            details = extended(
                name, folder, attempt, row, normal, schemas, tests, receipts
            )
            complete = all(v is True for v in details["checks"].values())
        else:
            details = multi(
                name, folder, attempt, result, row, normal, observed["driver"]
            )
            complete = details["all_turns_verified"]
        counts[order[2]].update(
            attempts=1,
            delivered=int(normal),
            observed_turns=len(proof),
            all_probes=int(complete),
            delivered_and_all_probes=int(complete and normal),
        )
        output.append(
            {
                "order": order,
                "result": key,
                "delivered": normal,
                "session_receipts": proof,
                **details,
            }
        )
    return {
        "task": name,
        "scope": "Delivery, native continuity and specific independent probes. Not a task score. CLI option support, docs, test scope and claims require independent review.",
        "sources": sources,
        "arms": dict(counts),
        "attempts": output,
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    for key in (
        "root",
        "registration",
        "continuation",
        "collection",
        "folder",
        "output",
    ):
        cli.add_argument(key, type=Path)
    cli.add_argument("name", choices=["D17", "D18", "D19", "D20"])
    for key in ("tests", "mapping", "reference"):
        cli.add_argument("--" + key, type=Path)
    args = vars(cli.parse_args())
    output = args.pop("output")
    result = review(**args)
    save(output, result)
    print(result["task"], result["arms"])
