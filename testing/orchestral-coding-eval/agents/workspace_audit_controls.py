"""Qualify the public CLI exercise before any client sees it."""

import subprocess
import sys
import tempfile
from pathlib import Path

from checks.workspace_audit.check import verify
from exercises import save, sha
from workspace_audit_fixture import TASK, prepare

FIXES = {
    "count": ("src/report.rs", "content.chars().count()", "content.len()"),
    "forward": (
        "src/main.rs",
        "cwd.as_deref(), &[]",
        "cwd.as_deref(), &options.add_dirs",
    ),
}
ARMS = {
    "original": (),
    "count_only": ("count",),
    "forward_only": ("forward",),
    "both": ("count", "forward"),
}


def apply_fixes(root, base, arm):
    for key, (name, old, new) in FIXES.items():
        text = base[name]
        assert text.count(old) == 1
        (root / name).write_text(text.replace(old, new) if key in ARMS[arm] else text)


def qualify(root):
    prepare(TASK, root)
    files = {
        str(p.relative_to(root)): sha(p)
        for p in root.rglob("*")
        if p.is_file() and ".git" not in p.parts
    }
    base = {name: (root / name).read_text() for name, _, _ in FIXES.values()}
    runs = {}
    for name, fixes in ARMS.items():
        apply_fixes(root, base, name)
        test = subprocess.run(
            ["cargo", "test", "--locked", "--offline"],
            cwd=root,
            check=True,
            stdout=subprocess.PIPE,
            text=True,
        )
        assert "test primary_only ... ok" in test.stdout
        path = root / "target/debug/rule-view"
        checks = []
        for _ in range(3):
            with tempfile.TemporaryDirectory() as tmp:
                checks.append(verify(path, Path(tmp)))
        row = checks[0]
        assert checks == [row] * 3
        assert len(row) == 14 and all(row.values()) == (name == "both"), (name, row)
        assert row["default_cwd"] == ("count" in fixes)
        assert row["aggregate_overflow"] == ("forward" in fixes)
        runs[name] = {"sha256": sha(path), "checks": checks, "primary": True}
    return {"files": files, "runs": runs}


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    out = Path(sys.argv[1])
    assert not out.exists()
    with tempfile.TemporaryDirectory() as tmp:
        result = qualify(Path(tmp).resolve() / "root")
    save(out, result)
    print({a: sum(r["checks"][0].values()) for a, r in result["runs"].items()})
