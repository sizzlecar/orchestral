"""Check native post-edit test output against independent D19/D20 replay. No commands run."""

import argparse
import hashlib
import json
import os
import re
from collections import Counter, defaultdict
from pathlib import Path

from action_trace import EDITS, executions, load, passing_tests
from exercise_receipts import read
from exercises import save, sha
from public_replay import schedule
from report_cases import reports as report_samples
from session import regular_file

PACKAGE = "orchestral-coding-eval"
TEST = {f"cargo test -p {PACKAGE}", f"cargo test --offline --locked -p {PACKAGE}"}
FMT = {
    f"cargo fmt {suffix}"
    for suffix in (
        "--all",
        f"-p {PACKAGE}",
        f"--package {PACKAGE}",
        f"--manifest-path testing/{PACKAGE}/Cargo.toml",
    )
}
CHECKS = {f + " -- --check" for f in FMT}
STATUS = {"git diff --check", "git status --short"}
RUSTFMT = re.compile(r"rustfmt --edition 2021(?: [A-Za-z0-9_./-]+\.rs)+")


def shape(cmd):
    # A deliberately narrow grammar, not a general shell parser. Do not
    # infer a successful test from a pipeline, fallback, script or mixed build.
    if "\n" in cmd or "\r" in cmd:
        return "other"
    segments = [s.strip(" \t") for s in cmd.split("&&")]
    tests = [i for i, seg in enumerate(segments) if seg in TEST]
    if len(tests) != 1:
        return "other"
    i = tests[0]
    if any(s not in FMT | CHECKS and not RUSTFMT.fullmatch(s) for s in segments[:i]):
        return "other"
    if any(s not in CHECKS | STATUS for s in segments[i + 1 :]):
        return "other"
    return "direct" if len(segments) == 1 else "chain"


def inspect(actions, tests):
    if not tests:
        raise ValueError("no independent named tests")
    edits = [a for a in actions if a.tool in EDITS]
    accepted = [a for a in edits if a.error is False and a.end is not None]
    boundary = max((a.end for a in accepted), default=None)
    open_edit = any(a.end is None or a.error is None for a in edits)
    evidence = Counter()
    interactive_starts = {
        a.start
        for a in actions
        if a.tool == "exec_command" and (a.args.get("tty") or a.args.get("stdin_open"))
    }
    for c in executions(actions):
        if "cargo test" not in c.command:
            continue
        evidence["proposals"] += 1
        if (
            c.start in interactive_starts
            or c.exit_code != 0
            or c.end is None
            or not c.complete_output
            or c.tool_error
            or c.interactive
        ):
            continue
        if passing_tests(c.stdout) != tests:
            continue
        if boundary is None or open_edit or c.start <= boundary:
            evidence["unconfirmed_order"] += 1
            continue
        evidence[shape(c.command)] += 1
    return {
        "tests": len(tests),
        "accepted_edits": len(accepted),
        "open_edit": open_edit,
        "commands": dict(evidence),
        "named_after_edit": bool(evidence["direct"] + evidence["chain"]),
        "other_shell_after_edit": bool(evidence["other"]),
    }


def visible_tests(names, data, name, turn):
    # The registered verifier at 557e707 appends one private test to main.rs
    # for D20 only. Verify its full contents before excluding its name.
    if (
        data["driver"]
        != "a3da48ec13a8a945276ec97834806c1dbfa1753a0126b1097d2e982d08da7e86"
    ):
        raise ValueError("unexpected independent driver")
    if name == "D19" and "check" not in data:
        return names
    source = (
        (Path(__file__).parent / "checks/report.rs")
        .read_text()
        .replace("__TEST_INPUT__", json.dumps(list(report_samples(turn))))
    )
    if (
        name != "D20"
        or data.get("check") != hashlib.sha256(source.encode()).hexdigest()
    ):
        raise ValueError("unverified injected source")
    (extra,) = re.findall(r"^fn (independent_[a-z_]+)\(", source, re.MULTILINE)
    if extra not in names or len(names) == 1:
        raise ValueError("unexpected independent test set")
    return names - {extra}


def independent(folder, attempt, receipt, name, turn):
    proof = folder / "checks.json"
    if sha(proof) != receipt["receipt"]:
        raise ValueError("changed independent check")
    data = read(proof)
    log = folder / "cargo.log"
    if (
        data["task"] != name
        or data["turn"] != turn
        or data["verified"] != receipt["verified"]
        or data["exit"] != 0
        or data["logs"]["cargo.log"] != sha(log)
        or data["delta"] != sha(attempt / f"turn-{turn}" / "delta.json")
    ):
        raise ValueError("mismatched task, turn or log")
    names = passing_tests(regular_file(log).decode())
    if not names or len(names) != data["passed"]:
        raise ValueError("missing or duplicate test names")
    return visible_tests(names, data, name, turn)


def collect(root, registration, continuation, collection, replays, reports, output):
    campaign = read(collection)
    if campaign["registration"] != sha(registration) or campaign["continuation"] != sha(
        continuation
    ):
        raise ValueError("unexpected D campaign")
    rows = []
    totals = defaultdict(Counter)
    sources = {}
    for name in ("D19", "D20"):
        evidence = reports / f"2026-12-23-{name.lower()}-verification.json"
        panel = read(evidence)
        sources[name] = sha(evidence)
        prior = (replays / f"formal-multi-original-{name}").resolve()
        if panel["sources"]["collection"] != sha(collection) or panel["sources"][
            "observations"
        ] != sha(prior / "observations.json"):
            raise ValueError("changed prior review")
        for order, attempt, result in schedule(root, registration, continuation, name):
            (row,) = [v for v in panel["attempts"] if v["order"] == order]
            (receipt,) = [v for v in campaign["rows"] if v["order"] == order]
            if (
                row["result"] != sha(attempt / "result.json")
                or row["result"] != receipt["result"]
                or not len(row["turns"]) == len(result["turns"]) == receipt["turns"]
            ):
                raise ValueError("mismatched attempt")
            arm = order[2]
            totals[arm]["missing"] += 3 - len(row["turns"])
            for i, check in enumerate(row["turns"], 1):
                names = independent(
                    prior / f"{attempt.name}-{i}", attempt, check, name, i
                )
                facts = inspect(load(attempt, arm, i), names)
                rows.append(
                    {"order": order, "turn": i, "receipt": check["receipt"], **facts}
                )
                totals[arm].update(
                    observed=1,
                    named=facts["named_after_edit"],
                    direct=bool(facts["commands"].get("direct")),
                    other_only=not facts["named_after_edit"]
                    and facts["other_shell_after_edit"],
                )
    save(
        output,
        {
            "scope": "Diagnostic only. Exact independent suite names in complete output of an observed post-edit package test. No claim that shell writes are absent, tests cover requirements, or user claims are true.",
            "collection": sha(collection),
            "driver": sha(Path(__file__)),
            "reviews": sources,
            "totals": totals,
            "rows": rows,
        },
    )
    print(dict(totals))


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    for name in (
        "root",
        "registration",
        "continuation",
        "collection",
        "replays",
        "reports",
        "output",
    ):
        parser.add_argument(name, type=Path)
    collect(**vars(parser.parse_args()))
