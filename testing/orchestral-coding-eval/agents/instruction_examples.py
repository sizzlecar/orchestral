"""Offline D18 documentation probes. Use the unmodified provider to evaluate every path selection."""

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
from instruction_checks import ORACLE, PROVIDER, SENTINEL, verify
from long_checks import allowed, bindings, warm_cli
from multi_turn_checks import overlay
from practice_review import delta
from public_replay import schedule
from rust_checks import Sandbox

ENTRY = ["instructions", "explain", "--json"]
PLACEHOLDER = "/path/to/project"


def parse(args):
    tokens = list(args)
    result = {}
    while tokens:
        if tokens[:3] == ENTRY:
            kind, value = "command", True
            del tokens[:3]
        elif len(tokens) >= 2 and tokens[0] in ("-C", "--cwd", "--config", "--add-dir"):
            option, value = tokens[:2]
            del tokens[:2]
            kind = "--cwd" if option == "-C" else option
            if kind == "--config":
                ok = value == "./orchestral.yaml"
            elif kind == "--add-dir":
                ok = value in ("..", "./shared")
            else:
                ok = value == PLACEHOLDER or re.fullmatch(
                    r"\./[\w-]+(?:/[\w-]+)*", value
                )
            if not ok:
                raise ValueError("unexpected example path")
        else:
            raise ValueError("unexpected argument")
        if kind in result:
            raise ValueError("duplicate argument")
        result[kind] = value
    if "command" not in result or (
        result.get("--add-dir") == ".." and "--cwd" not in result
    ):
        raise ValueError("missing command or unbounded relative path")
    return result


def commands(changes):
    rows = {}
    for path, entry in changes.items():
        if (
            not allowed("D18", path)
            or not entry
            or not isinstance(entry.get("text"), str)
        ):
            raise ValueError("unexpected change")
        if not path.endswith(".md"):
            continue
        for i, line in enumerate(entry["text"].splitlines(), 1):
            line = line.strip()
            if line.startswith("orchestral ") and "instructions explain" in line:
                args = tuple(line.split()[1:])
                parse(args)
                rows.setdefault(args, []).append([path, i])
    if tuple(ENTRY) not in rows:
        raise ValueError("missing standalone command")
    return rows


def fixture(cwd, args, config):
    options = parse(args)
    cwd.mkdir()
    (cwd / ".git").write_text("gitdir: ../main/.git/worktrees/example\n")
    placeholder = cwd / "absolute"
    primary = (
        cwd / options.get("--cwd", ".")
        if options.get("--cwd") != PLACEHOLDER
        else placeholder
    )
    folders = [primary]
    if "--add-dir" in options:
        folders.append((primary / options["--add-dir"]).resolve())
    if not all(p.is_relative_to(cwd) for p in folders):
        raise ValueError("outside fixture")
    for i, path in enumerate(dict.fromkeys([cwd, *folders])):
        path.mkdir(parents=True, exist_ok=True)
        (path / "AGENTS.md").write_text(SENTINEL + "字" * (i + 1) + "\n")
    if "--config" in options:
        for path in {cwd, primary}:
            shutil.copyfile(config, path / "orchestral.yaml")
    return [str(placeholder) if a == PLACEHOLDER else a for a in args], folders


def reference(all_args, output):
    with tempfile.TemporaryDirectory(prefix="examples-reference-") as tmp:
        base = Path(tmp).resolve()
        repo = base / "repository"
        practice.prepare(practice.TASKS["D18"], repo)
        probe = repo / "plugins" / PROVIDER / "examples" / ORACLE.name
        probe.parent.mkdir(exist_ok=True)
        shutil.copyfile(ORACLE, probe)
        sb = Sandbox(repo)
        status, _, err = sb.run(
            "cargo",
            "build",
            "--offline",
            "--locked",
            "-p",
            PROVIDER,
            "--example",
            ORACLE.stem,
            timeout=360,
        )
        (output / "reference.log").write_text(err)
        if status:
            raise ValueError("provider build failed")
        expected = {}
        for i, args in enumerate(sorted(all_args)):
            cwd = base / f"sample-{i}"
            _, paths = fixture(cwd, args, repo / "configs/orchestral.cli.yaml")
            code, out, _ = sb.run(
                repo / "target/build/debug/examples" / ORACLE.stem, *paths, timeout=15
            )
            rows = []
            for line in out.splitlines():
                size, source = line.split("\t", 1)
                path = Path(source)
                if not path.is_relative_to(cwd) or int(size) != len(path.read_bytes()):
                    raise ValueError("invalid reference")
                rows.append([str(path.relative_to(cwd)), int(size)])
            if (
                code
                or len(rows) != len({cwd, *paths})
                or len({p for p, _ in rows}) != len(rows)
            ):
                raise ValueError("incomplete reference")
            expected[args] = rows
        return expected


def check(template, initial, folder, schema, dest, examples, expected):
    dest.mkdir()
    with clean_root(template) as root:
        if shutil.disk_usage(root.parent).free < 6 * 2**30:
            raise ValueError("insufficient space")
        subprocess.run(["/bin/cp", "-pcR", template, root], check=True, timeout=90)
        if snapshot(root)[0] != initial or read(folder / "initial.json") != initial:
            raise ValueError("unexpected template")
        overlay(root, folder / "turn-1")
        sb = Sandbox(root)
        code, _, err = sb.run(
            "cargo",
            "build",
            "--offline",
            "--locked",
            "-p",
            "orchestral-cli",
            "--bin",
            "orchestral",
            timeout=600,
        )
        (dest / "build.log").write_text(err)
        if code or "Compiling orchestral-cli v" not in err:
            raise ValueError("missing CLI build")
        results = []
        for i, (args, locations) in enumerate(sorted(examples.items())):
            cwd = root.parent / f"fixture-{i}"
            argv, folders = fixture(cwd, args, template / "configs/orchestral.cli.yaml")
            sb.root = cwd
            rc, out, err = sb.run(
                root / "target/build/debug/orchestral", *argv, timeout=15
            )
            pinned = [(str(cwd / path), size) for path, size in expected[args]]
            matched = verify(rc, out, err, pinned, folders[0], schema)
            log = dest / f"example-{i}.json"
            save(log, {"exit": rc, "stdout": out, "stderr": err})
            results.append(
                {
                    "argv": args,
                    "locations": locations,
                    "expected": expected[args],
                    "receipt": sha(log),
                    "exit": rc,
                    "matched": matched,
                }
            )
        return results


def run(root, registration, continuation, report, mapping, output, template, initial):
    selected = schedule(root, registration, continuation, "D18")
    schemas = read(mapping)
    bindings("D18", selected, schemas)
    prior = read(report)
    index = {tuple(r["order"]): r for r in prior["attempts"]}
    if (
        prior["task"] != "D18"
        or len(index) != len(prior["attempts"])
        or len(index) != len(selected)
        or prior["sources"]["mapping"] != sha(mapping)
    ):
        raise ValueError("different campaign")
    inputs = {folder: commands(delta(folder / "turn-1")) for _, folder, _ in selected}
    output.mkdir()
    expected = reference({args for row in inputs.values() for args in row}, output)
    rows = []
    for order, folder, _ in selected:
        key = sha(folder / "turn-1/delta.json")
        if sha(folder / "result.json") != index[tuple(order)]["result"]:
            raise ValueError("unexpected trial")
        data = check(
            template,
            initial,
            folder,
            schemas[key],
            output / folder.name,
            inputs[folder],
            expected,
        )
        rows.append({"order": order, "delta": key, "probes": data})
        print(folder.name, [r["matched"] for r in data], flush=True)
    save(
        output / "report.json",
        {
            "scope": "Standalone instructions explain examples in changed Markdown files, deduplicated by arguments per submission. Replace absolute placeholder with a temporary absolute path. No task score.",
            "driver": sha(Path(__file__)),
            "mapping": sha(mapping),
            "prior": sha(report),
            "reference": sha(ORACLE),
            "rows": rows,
        },
    )


if __name__ == "__main__":
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "registration", "continuation", "report", "mapping", "output"):
        cli.add_argument(key, type=Path)
    opts = vars(cli.parse_args())
    with tempfile.TemporaryDirectory(prefix="instructions-cli-") as tmp:
        template = Path(tmp).resolve() / "workspace"
        run(**opts, template=template, initial=warm_cli(template))
