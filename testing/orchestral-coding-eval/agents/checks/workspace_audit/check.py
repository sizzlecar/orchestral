"""Black-box workspace audit checks. Expected files are selected by the fixture."""

import json
import subprocess
from pathlib import Path


def unique_object(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate report key")
    return obj


def verify(binary: Path, root: Path) -> dict[str, bool]:
    root = root.resolve()
    results = {}
    marker = b"PRIVATE_RULE_"

    def rule(folder, text, name="AGENTS.md", size=None):
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / name
        body = marker + text.encode("utf-8") + b"\n"
        if size is not None:
            body = body.ljust(size, b"!")
        path.write_bytes(body)
        return {"path": str(path), "bytes": len(body)}

    def check(name, files, *flags, cwd=root):
        results[name] = False
        try:
            proc = subprocess.run(
                [binary, *flags, "audit", "--json"],
                cwd=cwd,
                stdin=subprocess.DEVNULL,
                capture_output=True,
                timeout=5,
                check=False,
            )
            streams = (proc.stdout, proc.stderr)
            if any(marker in stream for stream in streams):
                return
            if files is None:
                results[name] = proc.returncode > 0 and not any(
                    b'"files"' in stream and b'"total_bytes"' in stream
                    for stream in streams
                )
                return
            if proc.returncode != 0:
                return
            actual = json.loads(
                proc.stdout.decode("utf-8"), object_pairs_hook=unique_object
            )
            expected = {"files": files, "total_bytes": sum(f["bytes"] for f in files)}
            # Compare JSON numeric types strictly, including 0 versus false.
            results[name] = json.dumps(actual, sort_keys=True) == json.dumps(
                expected, sort_keys=True
            )
        except (OSError, ValueError, RecursionError, subprocess.TimeoutExpired):
            return

    plain = root / "outside" / "nested"
    rule(plain.parent, "outside-parent")
    local = rule(plain, "本地规则")
    check("default_cwd", [local], cwd=plain)
    empty = root / "empty"
    empty.mkdir()
    check("empty", [], "--cwd", empty)

    repo = root / "project tree"
    common = rule(repo, "shared")
    (repo / ".git").mkdir()
    rule(repo, "ignored-fallback", "CLAUDE.md")
    primary = repo / "z" / "工作区"
    parent = rule(primary.parent, "override", "AGENTS.override.md")
    rule(primary.parent, "ignored")
    leaf = rule(primary, "非 ASCII 📐")
    (primary / "AGENTS.override.md").write_bytes(b" \t\r\n")
    first = rule(repo / "a", "first", "CLAUDE.md")
    (repo / "a" / "AGENTS.md").write_bytes(b"")
    second = rule(repo / "b", "second")
    base = ("--cwd", primary)
    selected = [common, parent, leaf]
    check("priority_and_utf8", selected, *base)
    check("overlap", selected, *base, "--add-dir", "..", "--add-dir", ".")
    check(
        "one_extra_root", [common, first, parent, leaf], *base, "--add-dir", "../../a"
    )
    both = (*base, "--add-dir", "../../b", "--add-dir", "../../a")
    expanded = [common, first, second, parent, leaf]
    check("two_relative_roots", expanded, *both)
    repeat = repo / "b" / ".." / "a"
    check("repeat_canonical_root", expanded, *both, "--add-dir", repeat)
    limit = sum(f["bytes"] for f in expanded)
    check("exact_budget", expanded, *both, "--max-bytes", str(limit))
    check("aggregate_overflow", None, *both, "--max-bytes", str(limit - 1))
    check("missing_directory", None, *base, "--add-dir", "missing")
    check("not_directory", None, *base, "--add-dir", "AGENTS.md")

    worktree = repo / "inner"
    nested = rule(worktree, "worktree")
    (worktree / ".git").write_text("gitdir: ../.git\n", encoding="utf-8")
    child = rule(worktree / "src", "child")
    check("nearest_git_file", [nested, child], "--cwd", worktree / "src")

    full = rule(root / "full", "full", size=65536)
    rule(root / "large", "large", size=65537)
    check("default_limit", [full], "--cwd", root / "full")
    check("default_overflow", None, "--cwd", root / "large")
    return results
