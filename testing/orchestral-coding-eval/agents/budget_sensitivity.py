"""Independently check which of two faults the public and added tests detect."""

import io
import json
import re
import subprocess
import sys
import tarfile
import tempfile
from itertools import product
from pathlib import Path

from a_campaign import CATALOG
from caller_format import replace_once
from exercise_receipts import read
from exercises import HERE, sha
from rust_checks import Sandbox


def main():
    catalog = read(CATALOG)
    (task,) = [t for t in catalog["tasks"] if t["id"] == "instruction-budget-contract"]
    (check,) = task["checks"]
    raw = subprocess.check_output(
        ["git", "archive", catalog["base_commit"]], cwd=HERE.parents[2]
    )
    tests = HERE.parent / "checks/instructions.rs"
    package = check["package"]
    target = check["target"].removeprefix("test:")
    source = Path("plugins") / package / "tests"
    public = "discovery"
    first, second = task["mutations"]
    fault = {
        first["path"]: "zero_instruction_budget_is_invalid",
        second["path"]: "aggregate_instruction_bytes_are_bounded",
    }
    if set(check["fail_to_pass"]) != set(fault.values()):
        raise ValueError("changed contract")
    rows = []
    for mask in product([False, True], repeat=2):
        with tempfile.TemporaryDirectory(prefix="budget-sensitivity-") as tmp:
            root = Path(tmp).resolve() / "repo"
            root.mkdir()
            with tarfile.open(fileobj=io.BytesIO(raw)) as tf:
                tf.extractall(root, filter="data")
            visible = root / source / (public + ".rs")
            extra = root / source / (target + ".rs")
            if extra.exists() or not visible.is_file():
                raise ValueError("test visibility changed")
            extra.write_bytes(tests.read_bytes())
            expected = set()
            for inject, change in zip(mask, task["mutations"], strict=True):
                if inject:
                    path = root / change["path"]
                    path.write_text(
                        replace_once(
                            path.read_text(), change["before"], change["after"]
                        )
                    )
                    expected.add(fault[change["path"]])
            box = Sandbox(root)
            results = {}
            for suite, path, failures in [
                (public, visible, set()),
                (target, extra, expected),
            ]:
                names = set(
                    re.findall(
                        r"#\[test\]\s+(?:#\[cfg\(unix\)\]\s+)?fn (\w+)\(",
                        path.read_text(),
                    )
                )
                if not names or (
                    suite == target
                    and names != set(check["pass_to_pass"] + check["fail_to_pass"])
                ):
                    raise ValueError("unexpected test selection")
                code, out, err = box.run(
                    "cargo",
                    "test",
                    "--offline",
                    "--locked",
                    "-p",
                    package,
                    "--test",
                    suite,
                    "--",
                    "--test-threads=1",
                    timeout=240,
                )
                passed = re.findall(r"^test (\w+) \.\.\. ok$", out, re.MULTILINE)
                failed = re.findall(r"^test (\w+) \.\.\. FAILED$", out, re.MULTILINE)
                if (
                    code != (101 if failures else 0)
                    or sorted(failed) != sorted(failures)
                    or sorted(passed) != sorted(names - failures)
                    or f"{len(passed)} passed; {len(failed)} failed; 0 ignored;"
                    not in out
                ):
                    raise ValueError(
                        f"{suite} mismatch {mask} {code} {passed} {failed} {err[-300:]}"
                    )
                results[suite] = {
                    "exit": code,
                    "passed": sorted(passed),
                    "failed": sorted(failed),
                }
            rows.append(
                {
                    "injected": [
                        c["path"]
                        for c, enabled in zip(task["mutations"], mask, strict=True)
                        if enabled
                    ],
                    **results,
                }
            )
            print(mask, "ok", file=sys.stderr, flush=True)
    return {
        "scope": "Original visible discovery tests and independent contract suite in separate clean fault variants. No agent or stage credit.",
        "base": catalog["base_commit"],
        "catalog": sha(CATALOG),
        "checks": sha(tests),
        "driver": sha(Path(__file__)),
        "rows": rows,
    }


if __name__ == "__main__":
    print(json.dumps(main(), indent=2))
