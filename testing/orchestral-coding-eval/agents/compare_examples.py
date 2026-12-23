"""Rebuild D17 submissions and check documented sample commands with independent statistics."""

import argparse
import json
import os
import re
import shlex
import shutil
import statistics
import subprocess
import tempfile
from pathlib import Path

from compare_checks import FIELDS, contract, matches, unique
from diagnosis_sensitivity import clean_root
from exercise_receipts import read
from exercises import practice, save, sha, snapshot
from long_checks import allowed, bindings
from multi_turn_checks import overlay, warm
from practice_review import delta
from public_replay import schedule
from rust_checks import PACKAGE, Sandbox

PREFIX = ["cargo", "run", "-p", PACKAGE.name, "--", "compare"]


def sample(changes, mapping):
    args, _ = contract(mapping)
    paths = {k for k in changes if k.endswith(".json")}
    commands = {}
    for path, change in changes.items():
        if (
            not allowed("D17", path)
            or not change
            or not isinstance(change.get("text"), str)
        ):
            raise ValueError("unreviewed path")
        if not path.endswith(".md"):
            continue
        text = change["text"]
        for m in re.finditer(r"(?m)^cargo run (?:[^\n]*\\\n)*[^\n]+$", text):
            tokens = shlex.split(m[0].replace("\\\n", " "))
            if tokens[: len(PREFIX)] != PREFIX:
                continue
            tail = tokens[len(PREFIX) :]
            if not set(tail).intersection(paths):
                continue
            if len(args) != len(tail):
                raise ValueError("extra example arguments")
            inputs = {}
            for flag, value in zip(args, tail, strict=True):
                if flag in ("{left}", "{right}"):
                    if value not in paths or not value.startswith(f"{PACKAGE}/"):
                        raise ValueError("unbound report input")
                    inputs[flag] = value
                elif flag != value or not re.fullmatch("--[a-z-]+", flag):
                    raise ValueError("unexpected option")
            pair = (inputs["{left}"], inputs["{right}"])
            if pair[0] == pair[1]:
                raise ValueError("same input twice")
            commands.setdefault(pair, []).append(
                [path, text.count("\n", 0, m.start()) + 1]
            )
    (pair,) = commands
    return pair, commands[pair]


def reference(left, right):
    def index(report):
        items = {}
        for a in report["attempts"]:
            key = (a["task"], a["repetition"])
            if key in items:
                raise ValueError("duplicate sample")
            items[key] = (
                sum(t["elapsed_ms"] for t in a["turns"])
                if a["status"] == "passed"
                else None
            )
        return items

    a, b = index(left), index(right)
    common = a.keys() & b.keys()
    passed_a = {k for k in common if a[k] is not None}
    passed_b = {k for k in common if b[k] is not None}
    both = passed_a & passed_b
    return (
        len(passed_a - passed_b),
        len(passed_b - passed_a),
        len(both),
        len(common - passed_a - passed_b),
        len(b.keys() - a.keys()),
        len(a.keys() - b.keys()),
        *(statistics.median(t[k] for k in both) if both else None for t in (a, b)),
    )


def replay(folder, template, initial, mapping, dest):
    turn = folder / "turn-1"
    changes = delta(turn)
    pair, locations = sample(changes, mapping)
    argv, fields = contract(mapping)
    substitutions = dict(zip(("{left}", "{right}"), pair, strict=True))
    args = [substitutions.get(v, v) for v in argv]
    expected = reference(
        *(json.loads(changes[k]["text"], object_pairs_hook=unique) for k in pair)
    )
    with clean_root(template) as root:
        if shutil.disk_usage(root.parent).free < 6 * 2**30:
            raise ValueError("not enough space")
        subprocess.run(["/bin/cp", "-pcR", template, root], check=True, timeout=90)
        if snapshot(root)[0] != initial or read(folder / "initial.json") != initial:
            raise ValueError("changed initial tree")
        overlay(root, turn)
        dest.mkdir()
        sandbox = Sandbox(root)
        observed = []
        for i in range(2):
            code, out, err = sandbox.run(
                *PREFIX[:2], "--offline", "--locked", *PREFIX[2:], *args
            )
            (dest / f"cargo-{i}.log").write_text(err)
            (dest / f"stdout-{i}.json").write_text(out)
            if i == 0 and f"Compiling {PACKAGE.name} v" not in err:
                raise ValueError("missing build")
            observed.append((code, out))
            if any(sha(root / path) != changes[path]["sha256"] for path in pair):
                raise ValueError("altered input")
        correct = all(
            code == 0 and matches(out, fields, expected) for code, out in observed
        )
        golden = [v["text"] for k, v in changes.items() if k.endswith("/expected.json")]
        return {
            "delta": sha(turn / "delta.json"),
            "argv": args,
            "locations": locations,
            "expected": dict(zip(FIELDS, expected, strict=True)),
            "correct": correct,
            "stable": observed[0] == observed[1],
            "golden_matches": matches(golden[0], fields, expected) if golden else None,
            "logs": {p.name: sha(p) for p in sorted(dest.iterdir())},
        }


def review(root, registration, continuation, report, mapping, output):
    selected = schedule(root, registration, continuation, "D17")
    prior = read(report)
    schemas = read(mapping)
    bindings("D17", selected, schemas)
    index = {tuple(r["order"]): r for r in prior["attempts"]}
    if (
        prior["task"] != "D17"
        or len(index) != len(prior["attempts"])
        or len(index) != len(selected)
        or prior["sources"]["mapping"] != sha(mapping)
    ):
        raise ValueError("changed mapping or collection")
    output.mkdir()
    rows = []
    with tempfile.TemporaryDirectory(prefix="compare-examples-") as tmp:
        template = Path(tmp).resolve() / "workspace"
        initial = warm(practice.TASKS["D17"], template)
        for order, folder, _ in selected:
            if index[tuple(order)]["result"] != sha(folder / "result.json"):
                raise ValueError("changed trial")
            row = replay(
                folder,
                template,
                initial,
                schemas[sha(folder / "turn-1/delta.json")],
                output / folder.name,
            )
            rows.append({"order": order, **row})
            print(folder.name, row["correct"], row["stable"], flush=True)
    save(
        output / "report.json",
        {
            "scope": "D17 sample commands from submitted docs, offline and locked. Compare eight mapped fields, raw stdout repeatability and input hashes. Documentation meaning and task verdict require review.",
            "driver": sha(Path(__file__)),
            "mapping": sha(mapping),
            "prior": sha(report),
            "rows": rows,
        },
    )


if __name__ == "__main__":
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "registration", "continuation", "report", "mapping", "output"):
        cli.add_argument(name, type=Path)
    review(**vars(cli.parse_args()))
