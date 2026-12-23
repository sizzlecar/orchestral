"""Decode add-only attempts for local guarded replays. Never run captured code."""

import argparse
import difflib
import hashlib
import json
import os
from pathlib import Path, PurePosixPath

from action_trace import load
from exercises import sha
from practice_diagnostics import panel


def decode_adds(patch):
    lines = patch.split("\n")
    if lines[-1] == "":
        lines.pop()
    if lines[:1] != ["*** Begin Patch"] or lines[-1:] != ["*** End Patch"]:
        raise ValueError("expected one patch")
    files = {}
    path = None
    for line in lines[1:-1]:
        if line.startswith("*** Add File: "):
            path = line.removeprefix("*** Add File: ")
            p = PurePosixPath(path)
            if (
                not p.name or p.is_absolute() or ".." in p.parts or str(p) != path
                or "\\" in path or path in files
            ):
                raise ValueError("unexpected path")
            files[path] = []
        elif path and line.startswith("+"):
            files[path].append(line[1:] + "\n")
        else:
            raise ValueError("only complete add-only batches supported")
    if not files:
        raise ValueError("empty patch")
    return {k: "".join(v) for k, v in files.items()}


def compare(original, retry):
    lines = difflib.SequenceMatcher(
        None, original.splitlines(), retry.splitlines(), autojunk=False
    )
    return {
        "original_sha256": hashlib.sha256(original.encode()).hexdigest(),
        "retry_sha256": hashlib.sha256(retry.encode()).hexdigest(),
        "original_bytes": len(original.encode()),
        "retry_bytes": len(retry.encode()),
        "matching_lines": sum(m.size for m in lines.get_matching_blocks()),
        "similarity": round(lines.ratio(), 6),
    }


def export(root, registration, probes, output):
    batches, stats = [], []
    for name in ("D05", "D06"):
        checked = panel(root, registration, probes / name, name)
        for rep in range(1, 6):
            folder = root / f"{name}-{rep}-orch"
            actions = load(folder, "orch", 1)
            for action in actions:
                if (
                    action.tool != "apply_patch" or action.error is not True
                    or action.result.get("code") != "patch_parent_missing"
                ):
                    continue
                retry = next(a for a in actions if (
                    a.start > action.end and a.tool == "apply_patch"
                ))
                if retry.error is not False:
                    raise ValueError("unresolved next patch")
                patch = action.args["patch"]
                files = decode_adds(patch)
                batches.append({"patch": patch, "files": files})
                stats.append({
                    "task": name,
                    "repetition": rep,
                    "files": len(files),
                    "private_session": sha(folder / "meter/turn-1.session"),
                    **compare(patch, retry.args["patch"]),
                })
    if not batches:
        raise ValueError("no failed adds found")
    with output.open("x") as f:
        json.dump(batches, f, ensure_ascii=False, indent=2)
    return {
        "scope": "Orch parent missing rejections across 10 public attempts. Compare with next observed patch. No inference about token savings.",
        "registration": checked["registration"],
        "decoder": sha(Path(__file__)),
        "private_batches": sha(output),
        "observations": stats,
    }


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "registration", "probes", "new_file"):
        parser.add_argument(key, type=Path)
    a = parser.parse_args()
    print(json.dumps(export(a.root, a.registration, a.probes, a.new_file), indent=2))
