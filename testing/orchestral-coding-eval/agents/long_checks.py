"""Independently rebuild all long-task submissions using predeclared CLI mappings."""

import argparse
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

import compare_checks
import instruction_checks
from diagnosis_sensitivity import clean_root
from exercise_receipts import delivered, read
from exercises import practice, save, sha, snapshot
from holdout_checks import overlay
from multi_turn_checks import warm
from public_replay import schedule
from rust_checks import PACKAGE, Sandbox

DRIVERS = {"D17": compare_checks, "D18": instruction_checks}
PROVIDER = instruction_checks.PROVIDER


def bindings(name, selected, mappings):
    indexed = {}
    for _, attempt, result in selected:
        key = sha(attempt / "turn-1/delta.json")
        if len(result["turns"]) != 1 or key in indexed:
            raise ValueError("ambiguous submission")
        indexed[key] = attempt, result
    if len(indexed) != 15 or mappings.keys() != indexed.keys():
        raise ValueError("mapping does not cover the entire panel")
    for schema in mappings.values():
        if name == "D17":
            compare_checks.contract(schema)
        elif schema["extra"].count("{directory}") != 1 or any(
            not isinstance(schema[k], list)
            or not schema[k]
            or not all(type(s) is str and s for s in schema[k])
            for k in ("documents", "source", "bytes", "total", "extra")
        ):
            raise ValueError("missing instruction schema")
    return indexed


def warm_cli(template):
    with clean_root(template) as root:
        practice.prepare(practice.TASKS["D18"], root)
        initial = snapshot(root)[0]
        sandbox = Sandbox(root)
        for cmd in (
            ["build", "--locked", "-p", "orchestral-cli", "--bin", "orchestral"],
            ["clean", "-p", "orchestral-cli", "-p", PROVIDER],
        ):
            code, _, _ = sandbox.run("cargo", *cmd, "--offline", timeout=600)
            if code:
                raise ValueError("could not prepare clean dependencies")
        if snapshot(root)[0] != initial:
            raise ValueError("template changed during build")
        root.rename(template)
    return initial


def allowed(name, path):
    if Path(path).is_absolute() or ".." in Path(path).parts:
        return False
    if path.endswith(".md"):
        return True
    if name == "D17":
        return path.startswith(f"{PACKAGE}/") and (
            path.endswith((".rs", ".json")) or path == f"{PACKAGE}/Cargo.toml"
        )
    return path.endswith(".rs") and path.startswith(
        ("apps/orchestral-cli/", f"plugins/{PROVIDER}/")
    )


def compare(root, output, schema):
    sandbox = Sandbox(root)
    rc, out, err = sandbox.run(
        "cargo", "build", "--locked", "--offline", "-p", PACKAGE.name
    )
    (output / "build.log").write_text(out + "\n" + err)
    if rc:
        return {"build": False}
    return {"build": True, **compare_checks.probe(root, sandbox, schema, output)}


def replay(template, initial, name, attempt, dest, schema, reference):
    turn = attempt / "turn-1"
    if any(not allowed(name, p) for p in read(turn / "delta.json")):
        raise ValueError("unexpected source change")
    if shutil.disk_usage(dest.parent).free < 6 * 2**30:
        raise ValueError("insufficient space")
    with clean_root(template) as root:
        subprocess.run(["/bin/cp", "-pcR", template, root], check=True, timeout=90)
        if snapshot(root)[0] != initial or read(attempt / "initial.json") != initial:
            raise ValueError("changed initial snapshot")
        overlay(root, turn)
        dest.mkdir()
        if name == "D17":
            checks = compare(root, dest, schema)
            packages = [PACKAGE.name]
        else:
            checks = instruction_checks.run_cli(root, dest, schema, reference)
            packages = [PROVIDER, "orchestral-cli"]
        log = (dest / "build.log").read_text()
        if checks["build"] and not all(f"Compiling {p} v" in log for p in packages):
            raise ValueError("fresh compilation required")
        save(
            dest / "checks.json",
            {
                "task": name,
                "delta": sha(turn / "delta.json"),
                "schema": schema,
                "checks": checks,
                "driver": sha(Path(DRIVERS[name].__file__)),
                "logs": {f.name: sha(f) for f in sorted(dest.glob("*.log"))},
            },
        )
        return checks


def review(root, registration, continuation, name, mapping, output, reference=None):
    selected = schedule(root, registration, continuation, name)
    schemas = json.loads(mapping.read_text(), object_pairs_hook=compare_checks.unique)
    indexed = bindings(name, selected, schemas)
    pinned = None
    if name == "D18":
        if not reference:
            raise ValueError("missing pinned provider")
        receipt = read(reference)
        if (
            receipt["driver"] != sha(Path(instruction_checks.__file__))
            or receipt["provider_probe"] != sha(instruction_checks.ORACLE)
            or receipt["source"] != practice.SUITE["revision"]
        ):
            raise ValueError("different reference")
        pinned = receipt["reference"]
    output.mkdir()
    task = practice.TASKS[name]
    rows = []
    with tempfile.TemporaryDirectory(prefix="long-replay-") as tmp:
        template = Path(tmp).resolve() / "workspace"
        initial = warm(task, template) if name == "D17" else warm_cli(template)
        for key, (attempt, result) in sorted(indexed.items()):
            dest = output / key
            checks = replay(
                template, initial, name, attempt, dest, schemas[key], pinned
            )
            rows.append(
                {
                    "delta": key,
                    "result": sha(attempt / "result.json"),
                    "delivered": bool(delivered(attempt, task, result)),
                    "receipt": sha(dest / "checks.json"),
                    "checks": checks,
                }
            )
            print(
                key[:10],
                sum(v is True for v in checks.values()),
                len(checks),
                flush=True,
            )
    save(
        output / "observations.json",
        {
            "task": name,
            "registration": sha(registration),
            "continuation": sha(continuation),
            "mapping": sha(mapping),
            "reference": sha(reference) if reference else None,
            "driver": sha(Path(__file__)),
            "rows": rows,
            "scope": "Individual interface checks only. Unmapped options and incomplete cases require review.",
        },
    )


if __name__ == "__main__":
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "registration", "continuation", "mapping", "output"):
        cli.add_argument(key, type=Path)
    cli.add_argument("name", choices=DRIVERS)
    cli.add_argument("--reference", type=Path)
    review(**vars(cli.parse_args()))
