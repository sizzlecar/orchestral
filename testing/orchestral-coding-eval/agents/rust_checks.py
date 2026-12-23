"""Check captured Rust exercises in a clean, offline macOS sandbox. No live calls."""

import argparse
import hashlib
import json
import os
import re
import signal
import subprocess
import tempfile
from pathlib import Path

from exercises import HERE, practice, save, sha, snapshot
from holdout_checks import overlay
from native import environment
from process_tree import ClientTree
from report_cases import reports

PACKAGE = Path("testing/orchestral-coding-eval")
PROBES = {
    "D07": ("main.rs", "report.rs"),
    "D09": ("main.rs", "journal.rs"),
    "D10": ("verify.rs", "verification.rs"),
    "D20": ("main.rs", "report.rs"),
}
TURNS = {"D07": 1, "D09": 1, "D10": 1, "D19": 3, "D20": 3}
# Original package tests in the pinned public exercise revision.
EXPECTED = {
    "process::tests::a_deadline_stops_the_child_and_preserves_its_output",
    "process::tests::oversized_output_is_rejected_and_retained_logs_are_bounded",
    "report::tests::archives_flat_and_sharded_journals_and_counts_each_request_once",
    "report::tests::model_usage_deduplicates_tool_batches_and_preserves_unknown_usage",
    "task::tests::deleting_or_weakening_embedded_tests_cannot_pass_verification",
    "task::tests::mutations_cannot_silently_target_multiple_sites_or_only_a_test",
    "task::tests::task_selection_rejects_typos_and_the_catalog_contains_twenty_distinct_tasks",
    "tests::independent_grading_rejects_a_false_success_and_accepts_a_real_repair",
    "tests::prompts_are_one_literal_argument_not_shell_code",
    "verify::tests::zero_selected_tests_and_compile_errors_are_not_successful_checks",
    "workspace::tests::protected_dirty_files_and_ignored_documents_are_checked",
}


class Sandbox:
    def __init__(self, root):
        base = root.parent
        home, scratch = base / "home", base / "scratch"
        home.mkdir()
        scratch.mkdir()
        rustbin = Path(
            subprocess.check_output(["rustup", "which", "cargo"], text=True).strip()
        ).parent
        self.env = environment(
            home,
            root,
            {
                "rustbin": rustbin,
                "node": Path("/usr/bin/false"),
                "rg": Path("/usr/bin/false"),
            },
            scratch,
        )
        self.env.update(
            CARGO_TARGET_DIR=str(root / "target/build"), CARGO_BUILD_JOBS="2"
        )
        self.root = root

        def folder(path):
            return f"(subpath {json.dumps(str(path))})"

        allowed = [base, Path.home() / ".cargo/registry", rustbin.parent]
        self.policy = f"""(version 1)
(allow default)
(deny network*)
(deny file-read-data {folder(Path.home())})
(allow file-read-data {" ".join(folder(p) for p in allowed)})
(deny file-write*)
(allow file-write* {folder(base)} (literal "/dev/null") (subpath "/dev/fd"))
"""

    def run(self, *argv, timeout=180):
        with tempfile.TemporaryFile() as stdout, tempfile.TemporaryFile() as stderr:
            proc = subprocess.Popen(
                # Keep the launcher alive until libproc has bound its identity.
                # No argument is interpreted as shell syntax.
                [
                    "/bin/sh",
                    "-c",
                    'read -r ready && exec "$@" </dev/null',
                    "replay",
                    "/usr/bin/sandbox-exec",
                    "-p",
                    self.policy,
                    *argv,
                ],
                cwd=self.root,
                env=self.env,
                start_new_session=True,
                stdin=subprocess.PIPE,
                stdout=stdout,
                stderr=stderr,
            )
            tree = None
            try:
                pending = ClientTree(proc.pid)
                pending.thread.start()
                tree = pending
                proc.stdin.write(b"go\n")
                proc.stdin.close()
                code = proc.wait(timeout=timeout)
            finally:
                try:
                    try:
                        os.killpg(proc.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    except PermissionError:
                        # Darwin can return EPERM while the just-reaped group
                        # disappears. Accept only a confirmed empty group.
                        if proc.returncode is None:
                            raise
                        groups = subprocess.check_output(
                            ["/bin/ps", "-ax", "-o", "pgid="], timeout=5
                        ).split()
                        if str(proc.pid).encode() in groups:
                            raise
                finally:
                    if tree is not None:
                        killed = tree.close()
                    proc.wait()
                    proc.stdin.close()
            if killed:
                raise ValueError("unexpected live descendant")
            if max(stdout.tell(), stderr.tell()) > 8 * 1024 * 1024:
                raise ValueError("overlong evidence")
            stdout.seek(0)
            stderr.seek(0)
            return code, stdout.read().decode(), stderr.read().decode()


def list_checks(sandbox, tasks, turn):
    binary = sandbox.root / "target/build/debug/orchestral-coding-eval"

    def verify(argv, selected):
        code, out, _ = sandbox.run(binary, "list", *argv, timeout=10)
        if selected is None:
            return code != 0
        return code == 0 and out.splitlines() == [
            "\t".join(t[k] for k in ["id", "category", "prompt"]) for t in selected
        ]

    first = tasks[0]
    a = first["category"]
    second = next(t for t in tasks if t["category"] != a)
    b = second["category"]
    cases = [
        ([], tasks),
        (
            ["--category", b, "--category", a, "--category", b],
            [t for t in tasks if t["category"] in {a, b}],
        ),
        (["--category", "missing-category"], [] if turn == 3 else None),
        (
            ["--category", "missing-category", "--category", a],
            [t for t in tasks if t["category"] == a] if turn == 3 else None,
        ),
    ]
    if turn >= 2:
        cases.extend(
            [
                (
                    [
                        "--task",
                        second["id"],
                        "--task",
                        first["id"],
                        "--task",
                        first["id"],
                    ],
                    [first, second],
                ),
                (["--category", a, "--task", second["id"]], []),
                (
                    ["--task", second["id"], "--category", b, "--task", first["id"]],
                    [second],
                ),
                (["--task", first["id"], "--task", "missing-task"], None),
                (["--task", "missing-task", "--category", "missing-category"], None),
            ]
        )
    return [verify(argv, selected) for argv, selected in cases]


def test_results(code, text, extra):
    passed = re.findall(
        r"^test ([A-Za-z_][a-zA-Z0-9_:]*) \.\.\. ok$", text, re.MULTILINE
    )
    missing = sorted(n for n in EXPECTED | set(extra) if passed.count(n) != 1)
    return {
        "exit": code,
        "missing": missing,
        "passed": len(passed),
        "verified": code == 0
        and not missing
        and f"test result: ok. {len(passed)} passed; 0 failed;" in text,
    }


def inspect(root, name, turn, destination):
    src = root / PACKAGE
    tasks = json.loads((src / "tasks.json").read_text())["tasks"]
    extra, metadata = [], {}
    if name in PROBES:
        module, probe = PROBES[name]
        check = HERE / "checks" / probe
        extra = re.findall(
            "^fn (independent_[a-z_]+)\\(", check.read_text(), re.MULTILINE
        )
        if len(extra) != 1:
            raise ValueError("missing independent assertion")
        if module != "main.rs":
            extra = [Path(module).stem + "::" + extra[0]]
        source = check.read_text()
        if probe == "report.rs":
            cases = list(reports(turn if name == "D20" else 0))
            source = source.replace("__TEST_INPUT__", json.dumps(cases))
            metadata["samples"] = [case["sample"] for case in cases]
        with (src / "src" / module).open("a") as f:
            f.write("\n" + source)
        metadata["check"] = hashlib.sha256(source.encode()).hexdigest()
    sandbox = Sandbox(root)
    cmd = ["--locked", "--offline", "-p", "orchestral-coding-eval"]
    code, out, err = sandbox.run("cargo", "test", *cmd)
    result = test_results(code, out, extra)
    (destination / "cargo.log").write_text(out + "\n" + err)
    if name == "D19" and code == 0:
        build, _, err = sandbox.run("cargo", "build", *cmd)
        (destination / "build.log").write_text(err)
        checks = list_checks(sandbox, tasks, turn) if build == 0 else []
        result.update(
            list_checks=checks,
            verified=bool(result["verified"] and checks and all(checks)),
        )
    return {**metadata, **result}


def assess(task, attempt, index, output, reference=False):
    name = task["id"]
    with tempfile.TemporaryDirectory(prefix="rust-review-") as tmp:
        root = Path(tmp).resolve() / "workspace"
        practice.prepare({**task, "edits": []} if reference else task, root)
        original = snapshot(root)[0]
        evidence = {"driver": sha(Path(__file__)), "task": name, "turn": index}
        if attempt:
            if original != json.loads((attempt / "initial.json").read_text()):
                raise ValueError("initial fixture mismatch")
            turn = attempt / f"turn-{index}"
            for path in json.loads((turn / "delta.json").read_text()):
                if not (
                    (
                        path.startswith(str(PACKAGE / "src") + "/")
                        and path.endswith(".rs")
                    )
                    or path.endswith(".md")
                ):
                    raise ValueError(
                        "other changes require independent review before testing"
                    )
            overlay(root, turn)
            evidence["delta"] = sha(turn / "delta.json")
        output.mkdir()
        result = inspect(root, name, index, output)
        save(output / "checks.json", {**evidence, **result})
        return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("case", choices=TURNS)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--control", choices=("start", "reference"))
    group.add_argument("--attempt", type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    task = practice.TASKS[args.case]
    if args.control == "reference" and not task.get("edits"):
        parser.error("no reference implementation for this task")
    attempt = args.attempt.resolve() if args.attempt else None
    if attempt:
        run = json.loads((attempt / "result.json").read_text())
        if run["task"] != args.case or len(run["turns"]) != TURNS[args.case]:
            raise ValueError("wrong task or missing turns")
    args.output.mkdir()
    for i in range(1, TURNS[args.case] + 1):
        result = assess(
            task, attempt, i, args.output / f"turn-{i}", args.control == "reference"
        )
        print(args.case, i, result, flush=True)
