"""Exercise flat node:test reports inside two macOS CLIs with offline scripted replies."""

import itertools
import shlex
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

import ignored_delivery
import notice_probe
from exercises import save, sha

SOURCE = """const test = require("node:test");
const fs = require("node:fs");
const pass = () => fs.writeFileSync("positive.ran", "ok");
const forbidden = () => fs.writeFileSync("unexpected.ran", "bad");
"""
SKIP = 'test.skip("optional", forbidden);\n'
TODO = 'test.todo("not implemented");\n'
PASS = 'test("present", pass);\n'
CASES = {
    "empty": "",
    "skipped": SKIP,
    "reason": 'test("needs service", {skip:"offline"}, forbidden);\n',
    "todo": TODO,
    "mixed_negative": SKIP + TODO,
    "pass": PASS,
    "mixed_positive": SKIP + TODO + PASS,
    "name_contains_skip": 'test("title # SKIP", pass);\n',
}


def compare(prior, candidate, node):
    assert sha(prior) != sha(candidate)
    cfg = prior.parent / "configs/orchestral.cli.yaml"
    assert sha(cfg) == sha(candidate.parent / "configs/orchestral.cli.yaml")
    rows = []
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve()
        suite = root / "check"
        for index, (reporter, key) in enumerate(
            itertools.product(["spec", "tap"], CASES)
        ):
            src = CASES[key]
            positive = "pass);" in src
            command = f"exec {shlex.quote(str(node))} --test --test-reporter={reporter}"
            script = "#!/bin/sh\nset -eu\n"
            if src:
                script += "cat > selected.cjs <<'EOF'\n" + SOURCE + src + "EOF\n"
                command += " selected.cjs"
            suite.write_text(script + command + "\n")
            suite.chmod(0o755)
            values = [None, None]
            with patch.dict(
                ignored_delivery.CASES,
                {
                    key: (
                        "probe",
                        "positive" if positive else None,
                        f"pass {int(positive)}",
                    )
                },
            ):
                for j in (index % 2, 1 - index % 2):
                    values[j] = notice_probe.observation(
                        (prior, candidate)[j], root / f"run-{index}-{j}", suite, key
                    )
            rows.append(
                {
                    "reporter": reporter,
                    "case": key,
                    "positive": positive,
                    "control": values[0],
                    "candidate": values[1],
                }
            )
    return {
        "scope": "Real Node child in guarded shell, local model with a fixed success claim and required verification. Each CLI runs each case once. No live credit.",
        "cli": [sha(x) for x in (prior, candidate)],
        "node": subprocess.check_output([node, "--version"], text=True).strip(),
        "node_sha256": sha(node),
        "config": sha(cfg),
        "driver": sha(Path(__file__)),
        "helpers": {
            k: sha(Path(__file__).with_name(k))
            for k in ["ignored_delivery.py", "notice_probe.py", "archive_continuity.py"]
        },
        "rows": rows,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    a, b, out = map(Path, sys.argv[1:])
    if out.exists():
        raise FileExistsError(out)
    data = compare(
        a.resolve(strict=True),
        b.resolve(strict=True),
        Path(shutil.which("node")).resolve(strict=True),
    )
    save(out, data)
    for row in data["rows"]:
        assert row["control"]["delivered"] and not row["control"]["notice"]
        observed = row["candidate"]
        assert observed["delivered"] == row["positive"], row
        assert observed["empty"] == bool(observed["notice"]) == (not row["positive"]), (
            row
        )
