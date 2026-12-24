"""Compare public A instruction checks on fresh reference and seeded source trees."""

import argparse
import io
import os
import subprocess
import tarfile
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from exercises import HERE, save, sha
from response_rounds import read
from suite_visibility import CASE, END, START

CATALOG = HERE.parent / "tasks.json"
CHECKS = HERE.parent / "checks/instructions.rs"
PLUGIN = "orchestral-project-instructions-fs"
CORE = "orchestral-core"
EXTRA = f"plugins/{PLUGIN}/tests/coding_eval_contract.rs"
TASKS = (
    "instructions-path-validation",
    "instructions-overlap-dedup",
    "instruction-budget-contract",
)
OVERLAP = "instructions-overlap-dedup"
SPLITS = {
    "duplicates-only": "directories.sort();",
    "order-only": (
        "let mut seen = std::collections::BTreeSet::new();\n"
        "        directories.retain(|dir| seen.insert(dir.clone()));"
    ),
}
ORDER_CASE = "gitfile_boundary_excludes_parent_rules_and_empty_override_falls_back"


def suites(text):
    """Validate libtest output including exact suite sizes and terminal outcomes."""
    tests, current, size = {}, {}, None
    for line in text.splitlines():
        if start := START.fullmatch(line):
            if size is not None:
                raise ValueError("nested suite")
            size = int(start[1])
        elif case := CASE.fullmatch(line):
            if size is None or case[1] in current or case[1] in tests:
                raise ValueError("unbound or duplicate test")
            current[case[1]] = case[2].split(",")[0]
        elif line.startswith("test result:"):
            end = END.fullmatch(line)
            counts = [
                list(current.values()).count(k) for k in ("ok", "FAILED", "ignored")
            ]
            if (
                not end
                or size != len(current)
                or list(map(int, end.groups()[1:])) != counts
                or (end[1] == "FAILED") != bool(counts[1])
            ):
                raise ValueError("invalid suite counts")
            tests.update(current)
            current, size = {}, None
    if size is not None or not tests:
        raise ValueError("missing test output")
    return tests


def check(tree, logs, package, expected, target=None):
    name = target or package
    cmd = ["cargo", "test", "--locked", "--offline", "-p", package]
    if target:
        cmd += ["--test", target]
    out = subprocess.run(
        cmd,
        cwd=tree,
        check=False,
        capture_output=True,
        timeout=300,
        env={
            **os.environ,
            "CARGO_TARGET_DIR": str(tree.parent / "target"),
            "CARGO_TERM_COLOR": "never",
            "RUST_TEST_THREADS": "1",
        },
    )
    (logs / f"{name}.err").write_bytes(out.stderr)
    (logs / f"{name}.out").write_bytes(out.stdout)
    tests = suites(out.stdout.decode())
    if (
        out.returncode != (101 if expected else 0)
        or {k for k, v in tests.items() if v == "FAILED"} != expected
    ):
        raise ValueError(f"unexpected failures: {logs}/{name}")
    return tests


def replay(archive, folder, task):
    folder.mkdir()
    with tempfile.TemporaryDirectory(dir=folder) as tmp:
        tree = Path(tmp).resolve() / "source"
        with tarfile.open(fileobj=io.BytesIO(archive)) as tar:
            tar.extractall(tree, filter="data")
        injected = tree / EXTRA
        if injected.exists():
            raise ValueError("diagnostic already present")
        expected = set()
        hidden = False
        if task:
            for m in task["mutations"]:
                file = tree / m["path"]
                src = file.read_text()
                if src.count(m["before"]) != 1:
                    raise ValueError("ambiguous seed")
                file.write_text(src.replace(m["before"], m["after"]))
            (spec,) = task["checks"]
            expected = set(spec["fail_to_pass"])
            hidden = spec["target"] == "test:coding_eval_contract"
        if folder.name in SPLITS:
            # Separately restore ancestor ordering or uniqueness without
            # changing the registered fault or either set of assertions.
            source = tree / f"plugins/{PLUGIN}/src/lib.rs"
            marker = "let mut documents = Vec::new();"
            text = source.read_text()
            if text.count(marker) != 1:
                raise ValueError("ambiguous directory iteration")
            source.write_text(
                text.replace(marker, SPLITS[folder.name] + "\n        " + marker)
            )
        visible = set() if hidden else expected
        if folder.name in (OVERLAP, "order-only"):
            visible = {ORDER_CASE}
        results = {
            CORE: check(tree, folder, CORE, set()),
            PLUGIN: check(tree, folder, PLUGIN, visible),
        }
        injected.write_bytes(CHECKS.read_bytes())
        results["independent"] = check(
            tree, folder, PLUGIN, expected if hidden else set(), "coding_eval_contract"
        )
        return results


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("output", type=Path)
    args = ap.parse_args()
    output = args.output
    data = read(CATALOG)
    revision = data["base_commit"]
    if revision != "3cef7ef8abb644cb7ff9a8eaaaf7f14a0569a907":
        raise ValueError("incorrect source")
    tasks = {t["id"]: t for t in data["tasks"]}
    output.mkdir()
    archive = subprocess.check_output(
        ["git", "archive", "--format=tar", revision], cwd=HERE.parents[2]
    )

    def one(name):
        print(name, flush=True)
        task = tasks[OVERLAP] if name in SPLITS else tasks.get(name)
        results = replay(archive, output / name, task)
        save(output / name / "tests.json", results)
        return name, results

    with ThreadPoolExecutor(max_workers=2) as pool:
        raw = dict(pool.map(one, ("reference", OVERLAP, *SPLITS, TASKS[0], TASKS[2])))
    ref = raw["reference"]
    if any(v != "ok" for tests in ref.values() for v in tests.values()):
        raise ValueError("reference not green")
    summary = {}
    for name, by_scope in raw.items():
        summary[name] = {}
        for scope, tests in by_scope.items():
            if tests.keys() != ref[scope].keys() or "ignored" in tests.values():
                raise ValueError("changed test selection")
            summary[name][scope] = {
                "total": len(tests),
                "failed": sorted(k for k, v in tests.items() if v == "FAILED"),
            }
    save(
        output / "report.json",
        {
            "scope": "Public A reference and seeded variants. Cold isolated targets. The two package checks run before injecting the independent test. No agent attempts scored.",
            "base": revision,
            "catalog": sha(CATALOG),
            "independent": sha(CHECKS),
            "source": sha(Path(__file__)),
            "parser": sha(HERE / "suite_visibility.py"),
            "logs": {
                str(f.relative_to(output)): sha(f)
                for f in sorted(output.glob("*/*"))
                if f.is_file()
            },
            "results": summary,
        },
    )


if __name__ == "__main__":
    main()
