"""Build independent DevAudit executables. No submitted code in these builds."""

import shutil
import sys
import tempfile
from pathlib import Path

from exercise_receipts import read
from exercises import HERE, save, sha
from rust_checks import Sandbox
from workspace_audit_controls import FIXES, apply_fixes
from workspace_audit_fixture import TASK, prepare
from workspace_audit_replay import cli_checks

BASIS = HERE.parent / "reports/2026-12-26-workspace-audit-repeat.json"
MUTATIONS = {
    "directory": (
        "src/main.rs",
        "&options.add_dirs)?;\n            let files",
        "&[])?;\n            let files",
    ),
    "bytes": ("src/report.rs", "doc.content.len()", "doc.content.chars().count()"),
    "order": ("src/report.rs", ".iter()", ".iter().rev()"),
    "aggregate": (
        "src/source.rs",
        "remaining -= content.len() as u64;",
        "remaining = self.config.max_bytes;",
    ),
    "audit_stderr": (
        "src/report.rs",
        "let bytes = doc.content.len();",
        'eprintln!("{}", doc.content); let bytes = doc.content.len();',
    ),
    "list_stderr": (
        "src/main.rs",
        'println!("{}", file.source);',
        'eprintln!("{}", file.content); println!("{}", file.source);',
    ),
    "overflow_stderr": (
        "src/source.rs",
        "if bytes.len() as u64 > remaining {",
        'if bytes.len() as u64 > remaining { eprintln!("{}", String::from_utf8_lossy(&bytes));',
    ),
}


def build(work):
    root = work / "root"
    prepare(TASK, root)
    frozen = read(BASIS)["design"]["files"]
    for f, expected in frozen.items():
        assert sha(root / f) == expected
    source = {k: (root / k).read_text() for k, _, _ in FIXES.values()}
    apply_fixes(root, source, "both")
    base = {k: (root / k).read_text() for k, _, _ in MUTATIONS.values()}
    sb = Sandbox(root)
    outputs = work / "controls"
    outputs.mkdir()
    results = {}
    for case in ["reference", *MUTATIONS]:
        if case in MUTATIONS:
            name, old, new = MUTATIONS[case]
            assert base[name].count(old) == 1, (case, base[name].count(old))
            (root / name).write_text(base[name].replace(old, new))
        code, _, error = sb.run(
            "cargo", "build", "--bin", "rule-view", "--offline", "--locked"
        )
        assert code == 0, error[-1200:]
        executable = outputs / case
        shutil.copy2(root / "target/build/debug/rule-view", executable)
        if case in MUTATIONS:
            (root / name).write_text(base[name])
        with tempfile.TemporaryDirectory() as tmp:
            control = cli_checks(executable, Path(tmp).resolve())
        assert len(control["checks"]) == 14
        rejected = [name for name, ok in control["checks"].items() if not ok]
        assert (not rejected and control["same_list"]) == (case == "reference"), case
        results[case] = {
            "sha256": sha(executable),
            "rejected": rejected,
            "same_list": control["same_list"],
        }
        print(case, len(rejected), control["same_list"], flush=True)
    assert len({r["sha256"] for r in results.values()}) == len(results)
    assert {k: (root / k).read_text() for k in base} == base
    save(
        work / "qualified.json",
        {"source": sha(Path(__file__)), "task": sha(BASIS), "controls": results},
    )


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    build(Path(sys.argv[1]).resolve(strict=True))
