"""Independent DevIdle feature coverage at a reconstructed edit boundary."""

import hashlib
import json
import tempfile
from pathlib import Path

import practice_checks
from exercises import sha, snapshot

CHECK = Path(__file__).resolve().parent / "checks/idle"
PROBE = "e0bbdae09f0485d81f0ae3a2dd5ee984ca2733b2c0d6946a82c4f8f287c217aa"
SANDBOX = "9481197f38386d4bd8194a22b52bb8a0cb984ec6b1029627c95c88d65e23a529"
API = {
    "original",
    "explicit_default",
    "inclusive_ties",
    "threshold_filter",
    "outer_edges",
    "nested_touching",
    "unsorted",
    "large_ns",
    "random_union",
    "bad_threshold",
    "keyword_only",
    "original_validation",
    "report_validation",
}
CLI = {"cli_original", "cli_report", "cli_empty", "cli_invalid"}
SUITE = {"suite_passed", "added_tests"}


def checked_flags(result, log):
    lines = log.splitlines()
    if result["timeout"] or not lines:
        raise ValueError("no completed DevIdle probe")
    flags = json.loads(lines[0])
    if (
        not isinstance(flags, dict)
        or flags.keys() != API | CLI | SUITE
        or any(type(flag) is not bool for flag in flags.values())
    ):
        raise ValueError("incomplete DevIdle probe")
    passed = all(flags.values())
    if (
        result["behavior"] is not passed
        or result["exit"] != (0 if passed else 1)
        or lines[1:] != ([b"DevIdle behavioral probe passed"] if passed else [])
    ):
        raise ValueError("unreconciled DevIdle probe")
    return flags


def coverage(root: Path) -> dict:
    """Replay the frozen probe on a private copy, never in the edit workspace.

    Tests count successful unittest runs with more than three tests. Documentation
    only indicates the presence of usage terms, not the quality of the explanation.
    """
    if (
        sha(CHECK / "check.py") != PROBE
        or sha(Path(practice_checks.__file__)) != SANDBOX
    ):
        raise ValueError("DevIdle verifier changed")
    docs = []
    with tempfile.TemporaryDirectory() as tmp:
        scratch = Path(tmp).resolve()
        work = scratch / "workspace"
        work.mkdir()
        files, _ = snapshot(root)
        for key, entry in sorted(files.items()):
            src = root / key
            if "link" in entry:
                raise ValueError("linked files are not part of the DevIdle fixture")
            if src.suffix == ".pyc" or "__pycache__" in Path(key).parts:
                continue
            data = src.read_bytes()
            if hashlib.sha256(data).hexdigest() != entry["sha256"]:
                raise ValueError("edit snapshot changed during replay")
            dest = work / key
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(data)
            dest.chmod(entry["mode"] & 0o777)
            if (
                src.name != "LOCAL_NOTES.txt"
                and (
                    src.name.lower() == "readme"
                    or src.suffix.lower() in {".md", ".rst", ".txt"}
                )
                and (b"--idle-ns" in data or b"idle_ns" in data)
            ):
                docs.append(key)
        result, log = practice_checks.run_probe("DevIdle", work, scratch, checks=CHECK)
        flags = checked_flags(result, log)
    return {
        "api": all(flags[k] for k in API),
        "cli": all(flags[k] for k in CLI),
        "tests": all(flags[k] for k in SUITE),
        "docs": bool(docs),
        "docs_files": docs,
        "checks": flags,
        "probe": PROBE,
        "transcript": hashlib.sha256(log).hexdigest(),
    }
