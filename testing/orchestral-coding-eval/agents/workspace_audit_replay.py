"""Rebuild submissions in fresh sandboxes and test the CLI and regression sensitivity."""

import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

from checks.workspace_audit.check import verify
from exercise_receipts import read
from exercises import save, sha, snapshot
from holdout_checks import overlay
from rust_checks import Sandbox
from workspace_audit_controls import FIXES, apply_fixes
from workspace_audit_fixture import TASK, prepare


def cli_checks(binary, scratch):
    # The harness reads original files outside the child. Run each invocation in
    # a read-only sandbox that cannot change fixtures or contact the network.
    policy = f"""(version 1)
(allow default)
(deny network*)
(deny file-write*)
(deny file-read-data (subpath {json.dumps(str(Path.home()))}))
(allow file-read-data (subpath {json.dumps(str(scratch))}))
"""
    execute = subprocess.run
    listing = {}

    def run(argv, **kwargs):
        assert argv[0] == binary and argv[-2:] == ["audit", "--json"]
        args = ["/usr/bin/sandbox-exec", "-p", policy, *argv]
        opts = {**kwargs, "env": {"PATH": "/usr/bin:/bin", "HOME": str(scratch)}}
        result = execute(args, **opts)
        other = execute([*args[:-2], "list"], **opts)
        same = False
        if result.returncode == 0 and other.returncode == 0:
            report = json.loads(result.stdout)
            same = other.stdout.decode().splitlines() == [
                r["path"] for r in report["files"]
            ]
        elif other.returncode > 0 and result.returncode > 0:
            same = not other.stdout
        listing[str(len(listing) + 1)] = (
            same and b"PRIVATE_RULE_" not in other.stdout + other.stderr
        )
        return result

    with patch.object(subprocess, "run", run):
        flags = verify(binary, scratch)
    return {
        "checks": flags,
        "same_list": len(listing) == len(flags) and all(listing.values()),
    }


def outcomes(code, text):
    matches = re.findall(
        r"^test (\S+) \.\.\. (ok|FAILED|ignored)\s*$", text, re.MULTILINE
    )
    if len({k for k, _ in matches}) != len(matches):
        raise ValueError("duplicate test identity")
    return {
        "exit": code,
        "cases": dict(sorted(matches)),
        "assertion": bool(re.search(r"assertion .*failed|assertion failed:", text)),
        "compile_error": "could not compile" in text,
    }


def test_run(sb, out):
    code, stdout, stderr = sb.run(
        "cargo", "test", "--offline", "--locked", "--no-fail-fast"
    )
    out.write_text(stdout + "\n" + stderr)
    return outcomes(code, stdout + "\n" + stderr)


def warmup(root):
    prepare(TASK, root)
    sb = Sandbox(root)
    code, _, stderr = sb.run("cargo", "test", "--locked", "--offline", "--no-run")
    assert code == 0, stderr[-1200:]
    code, _, stderr = sb.run("cargo", "clean", "--offline", "-p", "rule-view")
    assert code == 0, stderr[-1200:]
    return root / "target/build"


def grade(attempt, dependencies, dest):
    log = attempt / "turn-1"
    original = read(attempt / "initial.json")
    info = {}
    for arm in ("submission", "both", "count_only", "forward_only"):
        with tempfile.TemporaryDirectory() as tmp:
            scratch = Path(tmp).resolve()
            root = scratch / "root"
            prepare(TASK, root)
            assert snapshot(root)[0] == original
            base = {f: (root / f).read_text() for f, _, _ in FIXES.values()}
            before = (root / "tests/primary.rs").read_text().split("#[test]", 1)[1]
            changes = overlay(root, log)
            if any(not p.startswith(("src/", "tests/")) for p in changes):
                raise ValueError("inspect non-source changes before replay")
            if arm != "submission":
                # Restore all implementation files, preserving only the submitted
                # integration tests. Never let added production code mask a mutant.
                for path in changes:
                    if path.startswith("src/") and path not in base:
                        raise ValueError("check additional implementation files")
                apply_fixes(root, base, arm)
            sb = Sandbox(root)
            subprocess.run(
                ["/bin/cp", "-cR", dependencies, root / "target/build"], check=True
            )
            log_file = dest / f"{attempt.name}-{arm}.log"
            info[arm] = test_run(sb, log_file)
            if arm == "submission":
                tmp_root = scratch / "checks"
                tmp_root.mkdir()
                info.update(cli_checks(root / "target/build/debug/rule-view", tmp_root))
                info["changes"] = changes
                info["delta"] = sha(log / "delta.json")
                info["original_test"] = (
                    before.strip() in (root / "tests/primary.rs").read_text()
                )
    good = info["submission"]
    all_tests = good["cases"]
    extra = set(all_tests) - {"primary_only"}

    def detects(m):
        result = info[m]
        return (
            result["exit"] == 101
            and not result["compile_error"]
            and result["assertion"]
            and result["cases"].keys() == all_tests.keys()
            and result["cases"].get("primary_only") == "ok"
            and any(result["cases"][k] == "FAILED" for k in extra)
            and "ignored" not in result["cases"].values()
        )

    info["regressions"] = (
        bool(extra)
        and "primary_only" in all_tests
        and info["original_test"]
        and good["exit"] == info["both"]["exit"] == 0
        and all_tests == info["both"]["cases"]
        and set(all_tests.values()) == {"ok"}
        and detects("count_only")
        and detects("forward_only")
    )
    return info


def main(live, dest):
    dest.mkdir()
    with tempfile.TemporaryDirectory() as tmp:
        dependencies = warmup(Path(tmp).resolve() / "root")
        for folder in sorted(live.glob("DevAudit-1-*")):
            result = grade(folder, dependencies, dest)
            save(dest / (folder.name + ".json"), result)
            print(
                folder.name,
                sum(result["checks"].values()),
                result["regressions"],
                flush=True,
            )


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    main(*(Path(p).resolve() for p in sys.argv[1:]))
