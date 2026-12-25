"""Offline timing and cache footprint of successive unittest commands in one CLI run."""

import http.server
import json
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from statistics import median

import archive_continuity as fixture
from exercises import save, sha

ARMS = ("previous", "candidate", "candidate_-B")
SOURCE = """import os, sys, unittest

class Check(unittest.TestCase):
    def test_square(self):
        number = int(os.environ['NUMBER'])
        self.assertEqual(number**2, sum(range(1, number*2, 2)))
        print(sys.version.split()[0], number, sys.pycache_prefix)
"""


def probe(cli, python, version, arm):
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), fixture.Fixture) as server,
    ):
        home = Path(tmp).resolve()
        root = home / "project"
        root.mkdir()
        (root / "test_square.py").write_text(SOURCE)
        cfg = home / "cli.yaml"
        cfg.write_bytes((cli.parent / "configs/orchestral.cli.yaml").read_bytes())
        observations = []
        prefixes = set()

        start = None

        def decide(body):
            nonlocal start
            if body["messages"][-1]["role"] == "tool":
                elapsed = time.monotonic_ns() - start
                assert fixture.last(body)["result"] == {"exit_code": 0}
                content = body["messages"][-1]["content"]
                stderr, stdout = re.findall(r"```text\n(.*?)\n```", content, re.DOTALL)
                assert "Ran 1 test in" in stderr and stderr.endswith("OK")
                actual, n, path = stdout.split(" ", 2)
                assert actual == version and int(n) == len(observations) + 1
                prefix = Path(path)
                assert prefix.is_absolute() and not (root / "__pycache__").exists()
                prefixes.add(prefix)
                assert len(prefixes) == (1 if arm == "previous" else int(n))
                files = [p.stat() for base in prefixes for p in base.rglob("*.pyc")]
                observations.append(
                    {
                        "roundtrip_ms": round(elapsed / 1e6, 3),
                        "pyc_files": len(files),
                        "pyc_bytes": sum(f.st_size for f in files),
                        "pyc_allocated_bytes": sum(512 * f.st_blocks for f in files),
                    }
                )
            if len(observations) == 5:
                return "Done"
            flag = "-B " if arm == "candidate_-B" else ""
            start = time.monotonic_ns()
            return "exec_command", {
                "cmd": f"NUMBER={len(observations) + 1} python3 {flag}-m unittest test_square"
            }

        server.decide = decide
        server.capacity = 131072
        server.error = None
        worker = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        worker.start()
        try:
            proc = subprocess.run(
                [
                    cli,
                    "--config",
                    cfg,
                    "--base-url",
                    f"http://127.0.0.1:{server.server_port}",
                    "--no-skills",
                    "--no-mcp",
                    "--session-id",
                    "timing",
                    "Check the implementation.",
                ],
                env={
                    "HOME": tmp,
                    "USER": "benchmark",
                    "TMPDIR": tmp,
                    "ORCHESTRAL_HOME": str(home / "settings"),
                    "PATH": str(python.parent) + ":/usr/bin:/bin",
                    "OPENAI_API_KEY": "offline",
                },
                cwd=root,
                capture_output=True,
                text=True,
                timeout=25,
                check=False,
            )
        finally:
            server.shutdown()
            worker.join()
        assert (
            not server.error
            and proc.returncode == 0
            and proc.stdout.strip() == "Done"
            and len(observations) == 5
        ), (server.error, proc.stderr[-300:])
        assert not any(p.exists() for p in prefixes)
        return observations


def main(old, new, output):
    python = Path(shutil.which("python3"))
    version = subprocess.check_output([python, "--version"], text=True).split()[1]
    report = json.loads(
        (
            Path(__file__).resolve().parents[1]
            / "reports/2026-12-26-python-recheck.json"
        ).read_text()
    )["cache"]
    for name, cli in zip(ARMS[:2], (old, new), strict=True):
        assert (
            sha(cli) == report[name]
            and sha(cli.parent / "configs/orchestral.cli.yaml") == report["config"]
        )
    rows = []
    for i in range(5):
        for arm in ARMS[i % 3 :] + ARMS[: i % 3]:
            run = probe(old if arm == "previous" else new, python, version, arm)
            rows.append(
                {
                    "arm": arm,
                    "rep": i + 1,
                    "commands": run,
                    "total_roundtrip_ms": round(sum(c["roundtrip_ms"] for c in run), 3),
                }
            )
    medians = {}
    for arm in ARMS:
        subset = [r for r in rows if r["arm"] == arm]
        medians[arm] = {
            "first_ms": median(r["commands"][0]["roundtrip_ms"] for r in subset),
            "total_roundtrip_ms": median(r["total_roundtrip_ms"] for r in subset),
            "last_pyc_allocated_bytes": median(
                r["commands"][-1]["pyc_allocated_bytes"] for r in subset
            ),
        }
    print(medians)
    save(
        output,
        {
            "scope": "Local Apple Silicon. Five fresh CLI runs per arm, five successive unittest launches per run without edits. Loopback tool round-trip including dispatch, sandbox, CLI and transport overhead. Allocated .pyc file blocks at command boundaries, excluding directory metadata. Explicit -B is a diagnostic control. No online or stage credit.",
            "python": version,
            "driver": sha(Path(__file__)),
            "fixture": sha(Path(fixture.__file__)),
            **{k: report[k] for k in ("previous", "candidate", "config")},
            "medians": medians,
            "rows": rows,
        },
    )


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    main(*(Path(x).resolve() for x in sys.argv[1:]))
