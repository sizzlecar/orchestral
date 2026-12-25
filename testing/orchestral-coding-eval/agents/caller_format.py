"""Replay only a fixed, offline formatter against both states of the three repairs."""

import io
import json
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

from action_trace import load
from caller_rotation import CATALOG, HERE, read, review, sha
from rust_checks import Sandbox


def replace_once(text, before, after):
    if not before or text.count(before) != 1:
        raise ValueError("ambiguous edit")
    return text.replace(before, after, 1)


def audit(archives):
    result = review(archives)
    plan = result["candidate"]["plan"]
    (task,) = [t for t in read(CATALOG)["tasks"] if t["id"] == plan["task"]]
    (change,) = task["mutations"]
    name = change["path"]
    if name != "core/orchestral-core/src/project_instructions.rs":
        raise ValueError("unexpected task path")
    raw = subprocess.check_output(["git", "archive", plan["base"]], cwd=HERE.parents[2])
    histories = read(HERE.parent / "reports/2026-12-26-caller-comparison.json")
    rows = []
    for root, group in zip(
        archives,
        [histories["previous"], histories["candidate"], result["candidate"]],
        strict=True,
    ):
        index = group["plan"]["order"].index("orch")
        folder = root / "jobs" / f"client-{index}" / plan["task"] / "attempt-1"
        patch = folder / "changes.patch"
        if sha(patch) != group["rows"][index]["patch"]:
            raise ValueError("unexpected patch")
        with tempfile.TemporaryDirectory() as temp:
            repo = Path(temp).resolve() / "source"
            repo.mkdir()
            with tarfile.open(fileobj=io.BytesIO(raw)) as tf:
                tf.extractall(repo, filter="data")
            path = repo / name
            expected = replace_once(path.read_text(), change["before"], change["after"])
            edits = [a for a in load(folder, "orch", 1) if a.tool == "file_edit"]
            states = []
            for a in edits:
                if a.error or a.args["path"] != name:
                    raise ValueError("unexpected edit")
                expected = replace_once(
                    expected, a.args["old_text"], a.args["new_text"]
                )
                states.append(expected)
            if len(states) < 2:
                raise ValueError("missing revision")
            box = Sandbox(repo)
            checks = []
            for text in states[-2:]:
                path.write_text(text)
                digest = sha(path)
                code, out, err = box.run(
                    "cargo", "fmt", "--all", "--", "--check", timeout=30
                )
                if (
                    sha(path) != digest
                    or err
                    or (code == 1 and not (out.startswith("Diff in ") and name in out))
                    or (code == 0 and out)
                    or code not in (0, 1)
                ):
                    raise ValueError(f"unexpected formatter result {code}: {err[:240]}")
                checks.append({"source": digest, "exit": code})
            path.write_text(
                replace_once(
                    subprocess.check_output(
                        ["git", "show", f"{plan['base']}:{name}"],
                        cwd=HERE.parents[2],
                        text=True,
                    ),
                    change["before"],
                    change["after"],
                )
            )
            subprocess.run(
                ["git", "apply", "--include=" + name, "-"],
                cwd=repo,
                input=patch.read_bytes(),
                check=True,
            )
            if sha(path) != checks[-1]["source"]:
                raise ValueError("final state differs from independently checked patch")
            rows.append(
                {
                    "binary": group["plan"]["clients"]["orch"]["sha256"],
                    "patch": sha(patch),
                    "checks": checks,
                }
            )
    return {
        "scope": "Local formatter only, before and after last recorded edit. No new task or timing credit.",
        "base": plan["base"],
        "formatter": subprocess.check_output(
            ["rustfmt", "--version"], text=True
        ).strip(),
        "driver": sha(Path(__file__)),
        "rows": rows,
    }


if __name__ == "__main__":
    print(json.dumps(audit([Path(s).resolve() for s in sys.argv[1:]]), indent=2))
