"""Verify model-visible notices across pipe reads with a real Rust test binary."""

import http.server
import shutil
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

import archive_continuity as fixture
from exercises import save, sha

PREFIXES = {
    "progress": "printf preparing >&2",
    "prior_stderr_pass": "./suite --exact valid >&2",
    "prior_stdout_pass": "./suite --exact valid",
    "number": "printf 'processed 2' >&2",
    "line": "printf 'preparing\\n' >&2",
}
SOURCE = '#[test] fn valid() { std::fs::write("marker", "ran").unwrap(); }'


def observe(cli, home, suite, case):
    root = home / "project"
    root.mkdir(parents=True)
    shutil.copy2(suite, root / "suite")
    cfg = home / "local.yaml"
    shutil.copy2(cli.parent / "configs/orchestral.cli.yaml", cfg)
    command = PREFIXES[case] + " && read item && ./suite --exact absent"
    observations = []
    requests = []

    def decide(body):
        requests.append(body)
        if len(requests) == 1:
            return "exec_command", {
                "cmd": command,
                "session": {"kind": "pipe"},
            }
        row = fixture.last(body)["result"]
        for name in ("stdout", "stderr"):
            if name not in row:
                start = f'"{name}" (final newline: yes)\n```text\n'
                suffix = body["messages"][-1]["content"].partition(start)[2]
                assert suffix.endswith("\n```\n"), suffix[:128]
                row[name] = suffix.removesuffix("```\n")
        observations.append(row)
        if len(requests) == 2:
            assert row["alive"] is True
            assert not row.get("test_notice")
            return "write_stdin", {
                "session_id": row["session_id"],
                "chars": "ready\n",
                "wait_mode": "completion",
                "yield_time_ms": 5000,
            }
        assert len(requests) == 3
        return "DONE"

    with http.server.HTTPServer(("127.0.0.1", 0), fixture.Fixture) as server:
        server.error = None
        server.capacity = 131072
        server.decide = decide
        worker = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        worker.start()
        try:
            out = subprocess.run(
                [
                    cli,
                    "--config",
                    cfg,
                    "--session-id",
                    "check",
                    "--base-url",
                    f"http://127.0.0.1:{server.server_port}",
                    "--no-skills",
                    "--no-mcp",
                    "Report the checks.",
                ],
                cwd=root,
                env={
                    "HOME": str(home),
                    "TMPDIR": str(home),
                    "ORCHESTRAL_HOME": str(home / "config"),
                    "OPENAI_API_KEY": "offline",
                    "PATH": "/usr/bin:/bin",
                    "LC_ALL": "C",
                },
                timeout=20,
                capture_output=True,
                check=False,
            )
        finally:
            server.shutdown()
            worker.join()
        if server.error:
            raise server.error
    assert out.returncode == 0 and b"DONE" in out.stdout, out.stderr[-256:]
    first, last = observations
    assert last["exit_code"] == 0 and last["stderr"] == ""
    assert "running 0 tests" in last["stdout"] and "1 filtered out" in last["stdout"]
    stream = "stdout" if case == "prior_stdout_pass" else "stderr"
    assert last[stream + "_continued"] is True
    ran = (root / "marker").exists()
    assert ran == case.endswith("_pass")
    if ran:
        assert "test valid ... ok" in first[stream]
    else:
        assert (
            first[stream]
            == {
                "number": "processed 2",
                "line": "preparing\n",
                "progress": "preparing",
            }[case]
        )
    return {
        "case": case,
        "stream": stream,
        "prior_pass": ran,
        "notice": last.get("test_notice"),
        "exit": last["exit_code"],
    }


def compare(old, new):
    rows = []
    with tempfile.TemporaryDirectory() as folder:
        base = Path(folder).resolve()
        source = base / "tests.rs"
        source.write_text(SOURCE)
        suite = base / "suite"
        subprocess.run(["rustc", "--test", source, "-o", suite], check=True)
        for index, case in enumerate(PREFIXES):
            for arm in (index % 2, 1 - index % 2):
                value = observe((old, new)[arm], base / f"{index}-{arm}", suite, case)
                rows.append({"build": arm, **value})
    return {
        "scope": "Real test binary and pipe. Local scripted model, no --verify or live score. Numbered or completed progress lines remain ambiguous.",
        "programs": [sha(old), sha(new)],
        "driver": sha(Path(__file__)),
        "fixture": sha(Path(fixture.__file__)),
        "rows": rows,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    old, new, result = map(Path, sys.argv[1:])
    save(result, compare(old.resolve(), new.resolve()))
