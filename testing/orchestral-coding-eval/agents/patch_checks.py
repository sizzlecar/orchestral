"""Check D08 via the original public tool boundary and independent regressions."""

import argparse
import json
import os
import re
import tempfile
from pathlib import Path

from exercises import HERE, practice, save, sha, snapshot
from holdout_checks import overlay
from rust_checks import Sandbox

PACKAGE = Path("core/orchestral-runtime")
PARSER = PACKAGE / "src/tools/builtin/patch_parser.rs"
SUITE = PACKAGE / "tests/apply_patch_tool.rs"
EXTRA = HERE / "checks/patch.rs"


def names(text):
    return set(re.findall(r"#\[(?:tokio::)?test\]\s+(?:async )?fn (\w+)\(", text))


def check_result(exit_code, text, expected):
    passed = re.findall(r"^test (?:\w+::)*(\w+) \.\.\. ok$", text, re.MULTILINE)
    missing = sorted(n for n in expected if passed.count(n) != 1)
    return {
        "exit": exit_code,
        "missing": missing,
        "passed": len(passed),
        "verified": bool(
            expected
            and not missing
            and exit_code == 0
            and f"test result: ok. {len(passed)} passed; 0 failed;" in text
        ),
    }


def candidate(root, attempt):
    run = json.loads((attempt / "result.json").read_text())
    if (
        run["task"] != "D08"
        or len(run["turns"]) != 1
        or snapshot(root)[0] != json.loads((attempt / "initial.json").read_text())
    ):
        raise ValueError("wrong task, turns or fixture")
    turn = attempt / "turn-1"
    for key in json.loads((turn / "delta.json").read_text()):
        if not (
            key.endswith(".md")
            or (
                key.endswith(".rs")
                and key.startswith(
                    (str(PACKAGE / "src") + "/", str(PACKAGE / "tests") + "/")
                )
            )
        ):
            raise ValueError("other changes require separate review")
    overlay(root, turn)
    return sha(turn / "delta.json")


def inspect(root, output, attempt=None, mutant=False):
    original = (root / SUITE).read_text()
    parser = names((root / PARSER).read_text())
    suite = original + "\n" + EXTRA.read_text()
    external = names(suite)
    if (
        len(parser) != 4
        or len(external) != len(names(original)) + 2
        or not names(original)
    ):
        raise ValueError("pinned tests changed")
    delta = candidate(root, attempt) if attempt else None
    if mutant:
        path = root / PARSER
        text = path.read_text()
        if text.count("if trailing_newline {") != 1:
            raise ValueError("ambiguous control mutation")
        path.write_text(text.replace("if trailing_newline {", "if !trailing_newline {"))
    probe = (root / SUITE).with_name("independent_patch.rs")
    with probe.open("x") as out:
        out.write(suite)
    sandbox = Sandbox(root)
    result = {
        "task": "D08",
        "source": practice.SUITE["revision"],
        "driver": sha(Path(__file__)),
        "sandbox": sha(HERE / "rust_checks.py"),
        "probe": sha(probe),
        "delta": delta,
        "mutant": mutant,
    }
    for key, expected, cmd in [
        (
            "integration",
            external,
            ["--test", "independent_patch", "--", "--test-threads=1"],
        ),
        ("parser", parser, ["--lib", "--", *sorted(parser)]),
    ]:
        code, out, err = sandbox.run(
            "cargo",
            "test",
            "--offline",
            "--locked",
            "-p",
            "orchestral-runtime",
            *cmd,
            timeout=480,
        )
        (output / (key + ".log")).write_text(out + "\n" + err)
        result[key] = check_result(code, out, expected)
    result["verified"] = (
        result["integration"]["verified"] and result["parser"]["verified"]
    )
    save(output / "checks.json", result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    choice = parser.add_mutually_exclusive_group(required=True)
    choice.add_argument("--control", choices=("reference", "mutant"))
    choice.add_argument("--attempt", type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    args.output.mkdir()
    with tempfile.TemporaryDirectory(prefix="patch-review-") as tmp:
        root = Path(tmp).resolve() / "workspace"
        practice.prepare(practice.TASKS["D08"], root)
        result = inspect(
            root,
            args.output,
            args.attempt.resolve() if args.attempt else None,
            args.control == "mutant",
        )
        print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
