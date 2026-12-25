"""Observe an exact --verify command with a real Rust test filter and a forced final reply."""

import argparse
import http.server
import json
import shutil
import subprocess
import tempfile
import threading
from pathlib import Path

from archive_continuity import Fixture, last
from candidate_supplement import identify, sha

SOURCE = """#[test] fn present() {}
#[test] fn failing() { panic!("fixture failure"); }
"""
ANSWER = "All selected checks passed."


def verification(name, strict):
    if not strict:
        return f"./suite --exact {name}"
    # Use the built-in shell only for these fixed literal filters.
    selected = {"other": "present", "mixed": "present failing"}.get(name, name)
    expected = "present" if name == "mixed" else name
    return (
        f"rc=0; out=$(./suite --color never --format pretty --exact {selected}) || rc=$?; "
        'printf "%s\\n" "$out"; test "$rc" -eq 0 && '
        f'printf "%s\\n" "$out" | grep -Fxq "test {expected} ... ok"'
    )


def observe(base, cli, suite, name, strict):
    root = base / "project"
    root.mkdir(parents=True)
    shutil.copy2(suite, root / "suite")
    cmd = verification(name, strict)
    env = {
        "HOME": str(base),
        "TMPDIR": str(base),
        "ORCHESTRAL_HOME": str(base / "config"),
        "OPENAI_API_KEY": "offline",
        "PATH": "/usr/bin:/bin",
        "LC_ALL": "C",
    }
    requests = []

    def decide(body):
        requests.append(body)
        assert len(requests) <= 2
        if len(requests) == 1:
            assert json.dumps(cmd)[1:-1] in body["messages"][0]["content"]
            return "exec_command", {"cmd": cmd}
        return ANSWER

    with http.server.HTTPServer(("127.0.0.1", 0), Fixture) as server:
        server.error = None
        server.decide = decide
        server.capacity = None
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
                    "--session-id",
                    "filter",
                    "--base-url",
                    f"http://127.0.0.1:{server.server_port}",
                    "--no-skills",
                    "--no-mcp",
                    "--verify",
                    cmd,
                    "Verify the requested check.",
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
        if server.error:
            raise server.error
    assert len(requests) == 2, result.stderr
    tool = last(requests[1])["result"]
    text = requests[1]["messages"][-1]["content"]
    assert "test result:" in text and not tool.get("truncated")
    count = {"absent": 0, "mixed": 2}.get(name, 1)
    assert f"running {count} test" in text
    assert ("test present ... ok" in text) == (name in ("present", "other", "mixed"))
    assert ("test failing ... FAILED" in text) == (name in ("failing", "mixed"))
    return {
        "filter": name,
        "mode": "named" if strict else "exit_only",
        "command_exit": tool["exit_code"],
        "tests_run": count,
        "notice_sent_to_model": "zero tests" in tool.get("test_notice", ""),
        "cli_exit": result.returncode,
        "forced_reply_printed": ANSWER in result.stdout,
        "verification_failure": "verification_failed" in result.stderr,
    }


def probe(package):
    cli, _, revision = identify(package)
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp).resolve()
        source = base / "suite.rs"
        suite = base / "suite"
        source.write_text(SOURCE)
        subprocess.run(["rustc", "--test", source, "-o", suite], check=True, timeout=30)
        rows = [
            observe(base / f"run-{rep}-{name}-{strict}", cli, suite, name, strict)
            for rep in range(1, 6)
            for strict in (False, True)
            for name in (
                ("absent", "present", "failing", "other", "mixed")
                if strict
                else ("absent", "present", "failing")
            )
        ]
    return {
        "scope": "Prescribed replies, real libtest outcomes. No model accuracy or task credit.",
        "revision": revision,
        "cli": sha(cli),
        "driver": sha(Path(__file__)),
        "fixture": sha(Path(__file__).with_name("archive_continuity.py")),
        "rustc": subprocess.check_output(["rustc", "--version"], text=True).strip(),
        "named_example": verification("present", True),
        "rows": rows,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("package", type=Path)
    args = parser.parse_args()
    print(json.dumps(probe(args.package.resolve()), indent=2))
