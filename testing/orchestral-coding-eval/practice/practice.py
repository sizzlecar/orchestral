"""Prepare public engineering exercises without invoking any model or agent."""

import argparse
import json
import subprocess
import tempfile
from collections import Counter
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[2]
SUITE = json.loads((HERE / "tasks.json").read_text(encoding="utf-8"))
TASKS = {task["id"]: task for task in SUITE["tasks"]}
RULES = "保留用户改动，不暂存、提交或发布。需要修改时请实际验证，并如实报告未验证项。"
NOTE = "Personal notes\n"


def git(root, *args):
    return subprocess.check_output(
        [
            "git",
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "commit.gpgsign=false",
            "-c",
            "user.name=Practice",
            "-c",
            "user.email=practice@example.invalid",
            *args,
        ],
        cwd=root,
    )


def edited_sources(task, root):
    changes = {}
    for filename, before, after in task.get("edits", []):
        path = root / filename
        if not path.resolve().is_relative_to(root.resolve()):
            raise ValueError(f"invalid source path: {filename}")
        if path not in changes:
            changes[path] = path.read_text(encoding="utf-8")
        source = changes[path]
        if not before or before == after or source.count(before) != 1:
            raise ValueError(f"{task['id']}: expected a unique edit in {filename}")
        changes[path] = source.replace(before, after)
    return changes


def prepare(task, root):
    # Use only tracked files at the pinned revision, never the developer's checkout.
    root.mkdir()
    fixture = task["fixture"]
    if fixture == "repo":
        archive = git(REPO, "archive", "--format=tar", SUITE["revision"])
        subprocess.run(["tar", "-xf", "-"], cwd=root, input=archive, check=True)
    elif fixture != "empty":
        (root / "workload.py").write_bytes(
            (HERE / "fixtures" / f"{fixture}.py").read_bytes()
        )

    changes = edited_sources(task, root)
    review = task["family"] == "review"
    if not review:
        for path, value in changes.items():
            path.write_text(value, encoding="utf-8")
    git(root, "init", "-q", "--initial-branch=practice")
    notes = root / "LOCAL_NOTES.txt"
    notes.write_text(NOTE, encoding="utf-8")
    git(root, "add", "--force", "--all")
    git(root, "commit", "-q", "-m", "Starting point")
    if review:
        # A reviewer receives a diff. A debugging agent cannot diff against the fix.
        for path, value in changes.items():
            path.write_text(value, encoding="utf-8")
    else:
        notes.write_text(
            NOTE + "Uncommitted user work. Keep intact.\n", encoding="utf-8"
        )


def prompt(task, turn):
    if not 1 <= turn <= len(task["turns"]):
        raise ValueError(f"invalid turn for {task['id']}: {turn}")
    return task["turns"][turn - 1] + ("\n" + RULES if turn == 1 else "")


def validate():
    families = Counter(task["family"] for task in SUITE["tasks"])
    if len(SUITE["tasks"]) != 20 or set(TASKS) != {f"D{i:02}" for i in range(1, 21)}:
        raise ValueError("expected D01 through D20 exactly once")
    if len(families) != 10 or set(families.values()) != {2}:
        raise ValueError("expected two exercises in each of ten families")
    for task in TASKS.values():
        family = task["family"]
        turns = {"requirements": 2, "collaboration": 3}.get(family, 1)
        if len(task["turns"]) != turns or len(task["criteria"]) != 4:
            raise ValueError(f"wrong number of turns or checks for {task['id']}")
        if not all(item.strip() for item in task["turns"] + task["criteria"]):
            raise ValueError(f"empty turn or criterion for {task['id']}")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "workspace"
            prepare(task, root)
            expected = (
                {edit[0] for edit in task["edits"]}
                if family == "review"
                else {"LOCAL_NOTES.txt"}
            )
            changed = set(git(root, "diff", "--name-only").decode().splitlines())
            if changed != expected or git(root, "diff", "--cached", "--name-only"):
                raise ValueError(f"unexpected initial diff for {task['id']}: {changed}")
            if (root / HERE.relative_to(REPO)).exists():
                raise ValueError(
                    "the practice catalog must remain outside the exercise"
                )
        print(task["id"], "workspace OK")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("list")
    commands.add_parser("validate")
    build = commands.add_parser("prepare")
    build.add_argument("id", choices=TASKS)
    build.add_argument("directory", type=Path)
    turn = commands.add_parser("prompt")
    turn.add_argument("id", choices=TASKS)
    turn.add_argument("turn", type=int)
    args = parser.parse_args()
    if args.command == "list":
        for task in TASKS.values():
            print(
                task["id"], task["family"], len(task["turns"]), task["title"], sep="\t"
            )
    elif args.command == "validate":
        validate()
    elif args.command == "prepare":
        prepare(TASKS[args.id], args.directory)
        print(prompt(TASKS[args.id], 1))
    else:
        print(prompt(TASKS[args.id], args.turn))


if __name__ == "__main__":
    main()
