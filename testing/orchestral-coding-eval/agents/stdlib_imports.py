"""Compare packaged CLIs with identical tests, shadowed modules and an offline model."""

import http.server
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from statistics import median

from archive_continuity import Fixture, last
from exercise_receipts import read
from exercises import save, sha

sources = {
    "queue_cli.py": "aba4391aa10b7ebd1596f40f45c4a9fa8d088cddf11bd0d94531141e79a0ed94",
    "test_queue_cli.py": "62ed9459d94c14232b3a47185c66df61b3b8394e2e655eea7b7664d6083b2c52",
}


def run(cli, cmd, files):
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Fixture) as server,
    ):
        base = Path(tmp).resolve()
        root = base / "work"
        root.mkdir()
        for k, h in sources.items():
            assert sha(files / k) == h
            shutil.copyfile(files / k, root / k)
        if cmd == SHADOW:
            (root / "fractions.py").write_text("value=7\n")
        obs = []

        def reply(body):
            if obs:
                elapsed = round((time.monotonic_ns() - obs[0]) / 1e6)
                msg = body["messages"][-1]["content"]
                obs.append([elapsed, last(body)["result"], msg])
                return "Done"
            obs.append(time.monotonic_ns())
            return "exec_command", {"cmd": cmd, "yield_time_ms": 10000}

        server.decide = reply
        server.error = None
        server.capacity = 131072
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            result = subprocess.run(
                [
                    cli,
                    "--config",
                    cli.parent / "configs/orchestral.cli.yaml",
                    "--base-url",
                    f"http://127.0.0.1:{server.server_port}",
                    "--no-mcp",
                    "--no-skills",
                    "--session-id",
                    "runner",
                    "--verify",
                    cmd,
                    "Check the implementation.",
                ],
                check=False,
                env={
                    "HOME": tmp,
                    "USER": "benchmark",
                    "TMPDIR": tmp,
                    "ORCHESTRAL_HOME": str(base / "settings"),
                    "OPENAI_API_KEY": "offline",
                    "PATH": "/opt/homebrew/bin:/usr/bin:/bin",
                },
                cwd=root,
                timeout=35,
                capture_output=True,
                text=True,
            )
        finally:
            server.shutdown()
            thread.join()
        assert (
            not server.error
            and result.returncode == 0
            and len(obs) == 2
            and result.stdout.strip() == "Done"
        ), (server.error, result.stderr[-300:], obs)
        assert obs[1][1]["exit_code"] == 0 and not list(root.rglob("*.pyc"))
        if cmd == SHADOW:
            assert (root / "fractions.py").read_text() == "value=9\n"
        return obs[1]


SHADOW = """python3 -S -c 'import fractions; assert fractions.value == 7' &&
python3 -S -c 'import os; p="fractions.py"; m=os.stat(p); open(p,"w").write("value=9\\n"); os.utime(p,ns=(m.st_atime_ns,m.st_mtime_ns))' &&
python3 -S -c 'import fractions; assert fractions.value == 9'"""
INSPECT = """python3 -c 'import sys,pathlib,tempfile
f=pathlib.Path(tempfile.__cached__)
print(sys.version.split()[0],sys.dont_write_bytecode,f.parent.is_symlink(),f.is_file())'"""
SUITE = "python3 -m unittest -v"
SMALL = """python3 -S -c 'import sys; assert sys.dont_write_bytecode'"""


def compare(old, package, files):
    archive = read(package / "archive.json")
    new = package / archive["archive"].removesuffix(".tar.gz") / "orchestral"
    assert (
        sha(new) == archive["executable_sha256"]
        and sha(package / archive["archive"]) == archive["sha256"]
    )
    assert (
        sha(old) == "62d3146b80586515beab67ab93c36804eb2c8a8cdad8c9560761abc52e2a4079"
    )
    arms = {"prior": old, "candidate": new}
    controls = {}
    for name, cli in arms.items():
        _, _, text = run(cli, INSPECT, files)
        result = re.search(r"(\d+\.\d+\.\d+) True (True|False) (True|False)", text)
        assert result
        assert result.groups()[1:] == (
            ("True", "True") if name == "candidate" else ("False", "False")
        )
        run(cli, SHADOW, files)
        controls[name] = {
            "python": result[1],
            "reads_installed_cache": result[2] == "True",
            "shadow": True,
        }
    rows = []
    for i in range(6):
        for name in reversed(arms) if i % 2 else arms:
            short = run(arms[name], SMALL, files)[0]
            elapsed, _, text = run(arms[name], SUITE, files)
            passed = re.search(r"Ran 3 tests in (\d+\.\d+)s\s+OK", text)
            assert passed, text[-500:]
            rows.append(
                {
                    "arm": name,
                    "pair": i + 1,
                    "suite_ms": elapsed,
                    "inside_ms": round(float(passed[1]) * 1000),
                    "short_ms": short,
                }
            )
    summary = {
        k: {
            field: median(r[field] for r in rows if r["arm"] == k)
            for field in ("suite_ms", "short_ms")
        }
        for k in arms
    }
    a, b = summary.values()
    return {
        "scope": "Local fixed model, identical submitted queue tests, CPython from Homebrew. Time from issuing tool call to next model request. Fresh workspace per command. Not a live-agent score.",
        "archive": archive,
        "source": sha(package / "orchestral-0.6.0-source.tar.gz"),
        "prior": sha(old),
        "files": sources,
        "driver": sha(Path(__file__)),
        "controls": controls,
        "rows": rows,
        "median_ms": summary,
        "speed_gate": b["suite_ms"] <= 0.8 * a["suite_ms"]
        and b["short_ms"] <= a["short_ms"] * 1.1 + 10,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    prior, pkg, files, out = map(Path, sys.argv[1:])
    save(out, compare(prior.resolve(), pkg.resolve(), files.resolve()))
