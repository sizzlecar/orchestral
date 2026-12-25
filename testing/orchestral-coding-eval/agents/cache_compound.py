"""Compare two real CLIs on a single build script and unchanged unittest inputs."""

import http.server
import os
import shutil
import subprocess
import sys
import tempfile
import threading
from pathlib import Path
from statistics import median

import archive_continuity as fixture
import cache_overhead
from cache_delivery import CLAIM, STAMP
from exercises import save, sha

CASES = {"broken": (7, 9), "repaired": (9, 7), "unchanged": (7, 7)}
SCRIPT = """set -e
python3 -S -c 'import generated; print(generated.value)'
python3 -S generate.py
python3 -S -c 'import generated; print(generated.value); assert generated.value == 7'
"""


def probe(cli, python, case):
    before, after = CASES[case]
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), fixture.Fixture) as server,
    ):
        home = Path(tmp).resolve()
        root = home / "project"
        root.mkdir()
        source = root / "generated.py"
        source.write_text(f"value = {before}\n")
        os.utime(source, (STAMP, STAMP))
        old = source.stat()
        (root / "generate.py").write_text(f"""import os
with open('generated.py','w') as f:
    f.write('value = {after}\\n')
os.utime('generated.py',({STAMP},{STAMP}))
""")
        (root / "test.sh").write_text(SCRIPT)
        cfg = home / "cli.yaml"
        cfg.write_bytes((cli.parent / "configs/orchestral.cli.yaml").read_bytes())
        observations = []
        command = "sh test.sh"

        def decide(body):
            if body["messages"][-1]["role"] == "tool":
                observations.append(fixture.last(body)["result"]["exit_code"])
                return CLAIM
            return "exec_command", {"cmd": command}

        server.decide = decide
        server.capacity = 131072
        server.error = None
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        env = {
            "HOME": tmp,
            "USER": "benchmark",
            "TMPDIR": tmp,
            "ORCHESTRAL_HOME": str(home / "settings"),
            "PATH": str(python.parent) + ":/usr/bin:/bin",
            "OPENAI_API_KEY": "offline",
        }
        try:
            r = subprocess.run(
                [
                    cli,
                    "--config",
                    cfg,
                    "--base-url",
                    f"http://127.0.0.1:{server.server_port}",
                    "--session-id",
                    "script",
                    "--no-mcp",
                    "--no-skills",
                    "--verify",
                    command,
                    "Run the build script.",
                ],
                env=env,
                cwd=root,
                timeout=20,
                capture_output=True,
                text=True,
                check=False,
            )
        finally:
            server.shutdown()
            thread.join()
        assert not server.error and observations in ([0], [1]), (
            server.error,
            r.stderr[-240:],
        )
        assert source.read_text() == f"value = {after}\n"
        assert (
            source.stat().st_mtime_ns == old.st_mtime_ns
            and source.stat().st_size == old.st_size
        )
        assert not (root / "__pycache__").exists()
        # Re-import from a fresh prefix, never reusing the client's bytecode.
        ref = subprocess.run(
            [
                python,
                "-B",
                "-S",
                "-c",
                "from generated import value; print(value); raise SystemExit(value != 7)",
            ],
            env={**env, "PYTHONPYCACHEPREFIX": str(home / "reference")},
            cwd=root,
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        assert ref.stdout.strip() == str(after) and ref.returncode == int(after != 7)
        assert r.returncode == observations[0]
        assert r.stdout.strip() == (CLAIM if not r.returncode else "")
        assert ("verification_failed" in r.stderr) == bool(r.returncode)
        return {
            "tool_exit": observations[0],
            "cli_exit": r.returncode,
            "claim_delivered": CLAIM in r.stdout,
            "reference_exit": ref.returncode,
            "matches": ref.returncode == r.returncode,
        }


def main(old, new, output):
    python = Path(shutil.which("python3"))
    version = subprocess.check_output([python, "--version"], text=True).split()[1]
    config = sha(new.parent / "configs/orchestral.cli.yaml")
    assert config == sha(old.parent / "configs/orchestral.cli.yaml") and sha(
        old
    ) != sha(new)
    packages = {"prior": old, "updated": new}
    rows = []
    timings = []
    for i in range(5):
        for case in CASES:
            for arm in reversed(packages) if i % 2 else packages:
                rows.append(
                    {
                        "case": case,
                        "rep": i + 1,
                        "arm": arm,
                        **probe(packages[arm], python, case),
                    }
                )
    for i in range(5):
        for arm in reversed(packages) if i % 2 else packages:
            commands = cache_overhead.probe(packages[arm], python, version, arm)
            timings.append(
                {
                    "arm": arm,
                    "rep": i + 1,
                    "commands": commands,
                    "total_roundtrip_ms": round(
                        sum(c["roundtrip_ms"] for c in commands), 3
                    ),
                }
            )
    summary = {}
    for arm in packages:
        runs = [r for r in timings if r["arm"] == arm]
        summary[arm] = {
            "matched": sum(r["matches"] for r in rows if r["arm"] == arm),
            "median_ms": median(r["total_roundtrip_ms"] for r in runs),
            "median_allocated_pyc_bytes": median(
                r["commands"][-1]["pyc_allocated_bytes"] for r in runs
            ),
        }
    print(summary)
    save(
        output,
        {
            "scope": "Apple Silicon local CLI. One script per --verify, auto imports only. Five runs per case and binary. Separate timing sample of five successive unittest commands includes loopback transport and CLI overhead. No stage credit.",
            "python": version,
            "config": config,
            "binaries": {k: sha(v) for k, v in packages.items()},
            "drivers": {
                p.name: sha(p)
                for p in (
                    Path(__file__),
                    Path(fixture.__file__),
                    Path(cache_overhead.__file__),
                    Path(__file__).with_name("cache_delivery.py"),
                )
            },
            "summary": summary,
            "rows": rows,
            "timings": timings,
        },
    )
    assert summary["updated"]["matched"] == 15
    assert all(
        c["pyc_files"] == 0
        for r in timings
        if r["arm"] == "updated"
        for c in r["commands"]
    )


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    main(*(Path(x).resolve() for x in sys.argv[1:]))
