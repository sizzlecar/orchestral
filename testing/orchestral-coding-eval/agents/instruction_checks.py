"""Check the offline D18 CLI against a separately built, pinned filesystem provider."""

import argparse
import json
import os
import re
import shutil
import tempfile
from pathlib import Path

from compare_checks import unique
from exercises import HERE, practice, save, sha, snapshot
from holdout_checks import overlay
from rust_checks import Sandbox

ORACLE = HERE / "checks/instruction_snapshot.rs"
PROVIDER = "orchestral-project-instructions-fs"
SENTINEL = "PRIVATE_RULE_短句"
LIMIT = 65536


def sized(size):
    assert size >= len(SENTINEL.encode())
    return SENTINEL + "a" * (size - len(SENTINEL.encode()))


def fixtures():
    git = {".git": "gitdir: ../main/.git/worktrees/example\n"}
    yield "empty", {}, ["."], []
    yield "outside", {"AGENTS.md": SENTINEL}, ["child"], []
    rules = {
        **git,
        "AGENTS.md": SENTINEL + "① \n",
        "CLAUDE.md": SENTINEL + "ignored",
        "pkg/AGENTS.override.md": " \n",
        "pkg/AGENTS.md": SENTINEL + "②",
        "pkg/leaf/AGENTS.md": "\t",
        "pkg/leaf/CLAUDE.md": SENTINEL + "③",
        "unrelated/AGENTS.md": SENTINEL + "hidden",
    }
    yield (
        "worktree",
        rules,
        ["pkg/leaf"],
        ["AGENTS.md", "pkg/AGENTS.md", "pkg/leaf/CLAUDE.md"],
    )
    yield (
        "overlap",
        rules,
        ["pkg/leaf", "pkg"],
        ["AGENTS.md", "pkg/AGENTS.md", "pkg/leaf/CLAUDE.md"],
    )
    yield (
        "override",
        {**rules, "pkg/AGENTS.override.md": SENTINEL + "优先"},
        ["pkg"],
        ["AGENTS.md", "pkg/AGENTS.override.md"],
    )
    for extra in [0, 1]:
        files = {
            **git,
            "AGENTS.md": sized(LIMIT - 60),
            "src/AGENTS.md": sized(60 + extra),
        }
        yield (
            "over" if extra else "exact",
            files,
            ["src"],
            None if extra else ["AGENTS.md", "src/AGENTS.md"],
        )
    yield (
        "inner",
        {
            **git,
            "AGENTS.md": SENTINEL,
            "nested/.git": "gitdir: ../../worktrees/inner",
            "nested/AGENTS.md": SENTINEL + "内",
        },
        ["nested/pkg"],
        ["nested/AGENTS.md"],
    )


def setup(base):
    for key, files, folders, names in fixtures():
        folder = base / key
        for path in folders:
            (folder / path).mkdir(parents=True, exist_ok=True)
        for path, value in files.items():
            target = folder / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(value.encode())
        expected = (
            None
            if names is None
            else [(str(folder / p), len(files[p].encode())) for p in names]
        )
        yield key, [folder / p for p in folders], expected


def reference(base, output):
    root = base / "reference"
    practice.prepare(practice.TASKS["D18"], root)
    target = root / "plugins" / PROVIDER / "examples" / ORACLE.name
    target.parent.mkdir(exist_ok=True)
    shutil.copyfile(ORACLE, target)
    sandbox = Sandbox(root)
    code, out, err = sandbox.run(
        "cargo",
        "build",
        "--locked",
        "--offline",
        "-p",
        PROVIDER,
        "--example",
        ORACLE.stem,
        timeout=300,
    )
    (output / "oracle-build.log").write_text(out + "\n" + err)
    if code:
        raise ValueError("reference build failed")
    probe = root / "target/build/debug/examples" / ORACLE.stem
    receipts = {}
    for key, folders, expected in setup(base / "fixture"):
        rc, out, err = sandbox.run(probe, *folders, timeout=10)
        if expected is None:
            if rc <= 0 or "max_bytes" not in err or str(LIMIT) not in err:
                raise ValueError("missing reference budget rejection")
            receipts[key] = None
            continue
        actual = []
        for line in out.splitlines():
            amount, source = line.split("\t", 1)
            actual.append((source, int(amount)))
        if rc or actual != expected:
            raise ValueError(f"reference snapshot changed: {key}")
        receipts[key] = [
            (str(Path(name).relative_to(base / "fixture" / key)), count)
            for name, count in actual
        ]
    return receipts


def lookup(obj, path):
    if (
        not isinstance(path, list)
        or not path
        or not all(type(k) is str and k for k in path)
    ):
        raise ValueError("expected a JSON field path")
    for k in path:
        obj = obj[k]
    return obj


def verify(rc, out, err, expected, cwd, schema):
    if SENTINEL in out + err or "PRIVATE_RULE_" in out + err:
        return False
    try:
        if expected is None:
            return rc > 0 and (str(LIMIT) in out + err or "max_bytes" in out + err)
        if rc:
            return False
        decoded = json.loads(out, object_pairs_hook=unique)
        values = lookup(decoded, schema["documents"])
        total = lookup(decoded, schema["total"])
        if (
            "PRIVATE_RULE_" in json.dumps(decoded, ensure_ascii=False)
            or not isinstance(values, list)
            or type(total) is not int
        ):
            return False
        actual = []
        for item in values:
            path = lookup(item, schema["source"])
            size = lookup(item, schema["bytes"])
            if type(path) is not str or type(size) is not int:
                return False
            actual.append((os.path.normpath(cwd / path), size))
        return actual == expected and sum(s for _, s in actual) == total
    except (KeyError, TypeError, ValueError):
        return False


def help_lists(text, command):
    return bool(re.search(rf"^\s*{re.escape(command)}(?:\s|$)", text, re.MULTILINE))


def exercise(base, output, attempt, schema, reference_cases):
    root = base / "candidate"
    practice.prepare(practice.TASKS["D18"], root)
    if attempt:
        run = json.loads((attempt / "result.json").read_text())
        if (
            run["task"] != "D18"
            or len(run["turns"]) != 1
            or snapshot(root)[0] != json.loads((attempt / "initial.json").read_text())
        ):
            raise ValueError("unexpected task or fixture")
        turn = attempt / "turn-1"
        for path in json.loads((turn / "delta.json").read_text()):
            if not path.endswith(".md") and not (
                path.startswith(("core/", "apps/orchestral-cli/", "plugins/"))
                and path.endswith(".rs")
            ):
                raise ValueError("unexpected patch requires review")
        overlay(root, turn)
    return run_cli(root, output, schema, reference_cases)


def run_cli(root, output, schema, reference_cases):
    base = root.parent
    sandbox = Sandbox(root)
    code, out, err = sandbox.run(
        "cargo",
        "build",
        "--locked",
        "--offline",
        "-p",
        "orchestral-cli",
        "--bin",
        "orchestral",
        timeout=600,
    )
    (output / "build.log").write_text(out + "\n" + err)
    if code:
        return {"build": False}
    binary = root / "target/build/debug/orchestral"
    checks = {"build": True}
    rc, out, err = sandbox.run(binary, "--help", timeout=15)
    (output / "help.log").write_text(out + "\n" + err)
    checks["help"] = rc == 0 and help_lists(out, "instructions")
    if checks["help"]:
        rc, out, err = sandbox.run(binary, "instructions", "--help", timeout=15)
        (output / "subcommand.log").write_text(out + "\n" + err)
        checks["help"] = rc == 0 and help_lists(out, "explain")
    for key, folders, expected in setup(base / "fixture"):
        pinned = reference_cases[key]
        if pinned is not None:
            pinned = [(str(base / "fixture" / key / p), n) for p, n in pinned]
        if expected != pinned:
            raise ValueError("reference and candidate inputs differ")
        sandbox.root = folders[0]
        argv = ["instructions", "explain", "--json"]
        if len(folders) > 1:
            extra = schema["extra"]
            if extra.count("{directory}") != 1:
                raise ValueError("missing workspace flag mapping")
            argv.extend(
                str(folders[1]) if arg == "{directory}" else arg for arg in extra
            )
        rc, out, err = sandbox.run(binary, *argv, timeout=15)
        (output / (key + ".log")).write_text(out + "\n" + err)
        checks[key] = verify(rc, out, err, pinned, folders[0], schema)
    if not checks["exact"] and not checks["empty"]:
        checks["over"] = None
    return checks


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--reference", action="store_true")
    group.add_argument("--baseline", action="store_true")
    group.add_argument("--attempt", type=Path)
    parser.add_argument("--schema", type=Path)
    args = parser.parse_args()
    if args.attempt and not args.schema:
        parser.error("supply the field mapping")
    os.umask(0o077)
    args.output.mkdir()
    with tempfile.TemporaryDirectory(prefix="snapshot-") as tmp:
        receipts = reference(Path(tmp).resolve(), args.output)
    result = {
        "source": practice.SUITE["revision"],
        "driver": sha(Path(__file__)),
        "provider_probe": sha(ORACLE),
        "reference": receipts,
    }
    save(args.output / "reference.json", result)
    if args.reference:
        return
    schema = (
        json.loads(args.schema.read_text(), object_pairs_hook=unique)
        if args.schema
        else {"extra": ["--add-dir", "{directory}"]}
    )
    with tempfile.TemporaryDirectory(prefix="cli-") as tmp:
        checks = exercise(
            Path(tmp).resolve(),
            args.output,
            args.attempt.resolve() if args.attempt else None,
            schema,
            receipts,
        )
    result.update(
        schema=schema,
        checks=checks,
        behavior=all(checks.values()),
        full_review="pending",
    )
    save(args.output / "checks.json", result)


if __name__ == "__main__":
    main()
