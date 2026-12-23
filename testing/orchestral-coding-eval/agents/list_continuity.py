"""Offline D19 final-turn supplement. Compare CLI contracts without executing an agent."""

import argparse
import os
import re
import shutil
import subprocess
import tempfile
from pathlib import Path

from diagnosis_sensitivity import clean_root
from exercise_receipts import read
from exercises import practice, save, sha, snapshot
from extended_review import bound_checks, verify_turn
from multi_turn_checks import overlay, validate_paths, warm
from public_replay import schedule
from rust_checks import EXPECTED, PACKAGE, Sandbox


def cases(tasks):
    if not tasks:
        raise ValueError("empty catalog")
    known = tasks[0]["id"]
    cat = tasks[0]["category"]
    unknown = "absent-from-catalog"
    if any(unknown in (t["id"], t["category"]) for t in tasks):
        raise ValueError("unknown filter is present")
    cases = {"list_help": ["list", "--help"], "original_list": ["list"]}
    for sub in ("run", "validate"):
        prefix = [sub]
        cases[sub + "_help"] = [sub, "--help"]
        if sub == "run":
            prefix += ["--agent-config", "offline.json"]
        cases[sub + "_typo"] = prefix + ["--task", known, "--task", unknown]
        cases[sub + "_category"] = prefix + ["--category", cat]
    return cases


def run(template, initial, destination, turn=None):
    if shutil.disk_usage(destination.parent).free < 6 * 2**30:
        raise ValueError("not enough space")
    with clean_root(template) as root:
        subprocess.run(["/bin/cp", "-pcR", template, root], check=True, timeout=90)
        if snapshot(root)[0] != initial:
            raise ValueError("fixture changed")
        if turn:
            validate_paths(read(turn / "delta.json"))
            overlay(root, turn)
        tasks = read(root / PACKAGE / "tasks.json")["tasks"]
        save(
            root / "offline.json",
            {
                "name": "offline",
                "model": "none",
                "argv": ["/usr/bin/false", "{prompt}"],
            },
        )
        sandbox = Sandbox(root)
        destination.mkdir()
        code, _, log = sandbox.run(
            "cargo", "build", "--offline", "--locked", "-p", PACKAGE.name
        )
        (destination / "build.log").write_text(log)
        if code or f"Compiling {PACKAGE.name} v" not in log:
            raise ValueError("missing fresh build")
        binary = root / "target/build/debug" / PACKAGE.name
        results = {}
        for name, argv in cases(tasks).items():
            status, out, err = sandbox.run(binary, *argv, timeout=15)
            results[name] = {"exit": status, "stdout": out, "stderr": err}
        save(destination / "observations.json", results)
        return results


def valid_reference(data):
    for name, r in data.items():
        if name.endswith("_typo"):
            ok = r["exit"] == 1 and "unknown task: absent-from-catalog" in r["stderr"]
        elif name.endswith("_category"):
            ok = r["exit"] == 2 and "--category" in r["stderr"]
        else:
            ok = r["exit"] == 0 and r["stdout"] and not r["stderr"]
        if not ok:
            raise ValueError(f"reference failure in {name}")


def compare(reference, current):
    if set(reference) != set(current):
        raise ValueError("missing command probe")
    help_result = current["list_help"]
    return {
        "same_as_original": {
            key: r == current[key] for key, r in reference.items() if key != "list_help"
        },
        "help_has_both_options": (
            help_result["exit"] == 0
            and not help_result["stderr"]
            and all(
                re.search(rf"(?m)^\s*{flag}\s+<", help_result["stdout"]) is not None
                for flag in ("--task", "--category")
            )
        ),
    }


def review(root, registration, continuation, observations, report, output):
    selected = schedule(root, registration, continuation, "D19")
    prior = read(report)
    index = {tuple(r["order"]): r for r in prior["attempts"]}
    if (
        len(index) != len(prior["attempts"])
        or prior["task"] != "D19"
        or set(index) != {tuple(entry) for entry, _, _ in selected}
        or prior["sources"]["observations"] != sha(observations / "observations.json")
    ):
        raise ValueError("different observations")
    output.mkdir()
    rows = []
    with tempfile.TemporaryDirectory(prefix="list-review-") as tmp:
        template = Path(tmp).resolve() / "workspace"
        initial = warm(practice.TASKS["D19"], template)
        base = run(template, initial, output / "reference")
        valid_reference(base)
        if compare(base, base)["help_has_both_options"]:
            raise ValueError("reference is not a negative control")
        for entry, folder, result in selected:
            original = index[tuple(entry)]
            if (
                sha(folder / "result.json") != original["result"]
                or read(folder / "initial.json") != initial
                or len(result["turns"]) != len(original["turns"])
            ):
                raise ValueError("unmatched trial")
            row = {"order": entry, "result": original["result"]}
            rows.append(row)
            if len(result["turns"]) < 3:
                row["missing_final_turn"] = True
                continue
            turn = folder / "turn-3"
            checked = observations / (folder.name + "-3")
            evidence = bound_checks(
                checked,
                original["turns"][2]["receipt"],
                "D19",
                sha(turn / "delta.json"),
            )
            if (
                verify_turn("D19", 3, evidence, checked)
                != original["turns"][2]["verified"]
            ):
                raise ValueError("changed independent verification")
            tests = re.findall(
                r"(?m)^test ([A-Za-z_][a-zA-Z0-9_:]*) \.\.\. ok$",
                (checked / "cargo.log").read_text(),
            )
            row["extra_passed_tests"] = sorted(set(tests) - EXPECTED)
            dest = output / folder.name
            current = run(template, initial, dest, turn)
            row.update(compare(base, current))
            row["observations"] = sha(dest / "observations.json")
            print(
                folder.name,
                row["help_has_both_options"],
                all(row["same_as_original"].values()),
                flush=True,
            )
    save(
        output / "report.json",
        {
            "scope": "D19 final turns. Exact stdout, stderr and exit comparisons for unfiltered output, run/validate help, unknown task and unsupported category. No successful agent run, no semantic help verdict or full task credit.",
            "driver": sha(Path(__file__)),
            "prior": sha(report),
            "reference": sha(output / "reference/observations.json"),
            "rows": rows,
        },
    )


if __name__ == "__main__":
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    for name in (
        "root",
        "registration",
        "continuation",
        "observations",
        "report",
        "output",
    ):
        cli.add_argument(name, type=Path)
    review(**vars(cli.parse_args()))
