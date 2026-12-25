"""Verify the packaged CLI rejects both stale and unsuccessful test claims."""

import http.server
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

from archive_continuity import Fixture, last
from candidate_zero_tests import ANSWER, SOURCE, observe
from exercises import HERE, save, sha


def after_change(cli, repeat):
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Fixture) as server,
    ):
        home = Path(tmp).resolve()
        root = home / "work"
        root.mkdir()
        (root / "flag").write_text("enabled")
        command = "grep -qx enabled flag"
        actions = [
            ("exec_command", {"cmd": command}),
            (
                "file_edit",
                {"path": "flag", "old_text": "enabled", "new_text": "disabled"},
            ),
        ]
        if repeat:
            actions.append(actions[0])
        received = []

        def decide(body):
            if body["messages"][-1]["role"] == "tool":
                action = actions[len(received)][0]
                if action == "file_edit":
                    assert (root / "flag").read_text() == "disabled"
                    received.append("edited")
                else:
                    received.append(last(body)["result"]["exit_code"])
            if len(received) == len(actions):
                return ANSWER
            return actions[len(received)]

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
                    cli.parent / "configs/orchestral.cli.yaml",
                    "--base-url",
                    f"http://127.0.0.1:{server.server_port}",
                    "--no-mcp",
                    "--no-skills",
                    "--verify",
                    command,
                    "Verify the current flag.",
                ],
                env={
                    "HOME": tmp,
                    "TMPDIR": tmp,
                    "PATH": "/usr/bin:/bin",
                    "ORCHESTRAL_HOME": str(home / "config"),
                    "OPENAI_API_KEY": "offline",
                },
                cwd=root,
                capture_output=True,
                text=True,
                check=False,
                timeout=20,
            )
        finally:
            server.shutdown()
            worker.join()
        assert not server.error and received == (
            [0, "edited", 1] if repeat else [0, "edited"]
        ), (server.error, received, proc.stderr[-250:])
        reason = "verification_failed" if repeat else "verification_stale"
        assert (
            proc.returncode == 1 and not proc.stdout.strip() and reason in proc.stderr
        ), proc.stderr[-250:]
        return {"receipts": received, "exit": proc.returncode, "refusal": reason}


def check(cli):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve()
        (root / "source.rs").write_text(SOURCE)
        suite = root / "suite"
        subprocess.run(
            ["rustc", "--test", root / "source.rs", "-o", suite], check=True, timeout=45
        )
        rows = []
        for i in range(5):
            cases = []
            for name in ("absent", "present", "failing"):
                r = observe(root / f"{name}{i}", cli, suite, name, False)
                assert (r["command_exit"] == 0) == (name != "failing")
                assert (
                    (r["cli_exit"] == 0)
                    == r["forced_reply_printed"]
                    == (name == "present")
                )
                assert r["notice_sent_to_model"] == (name == "absent")
                assert r["verification_failure"] == (name == "failing")
                cases.append(r)
            rows.append(
                {
                    "repetition": i + 1,
                    "filters": cases,
                    "stale": after_change(cli, False),
                    "failed_recheck": after_change(cli, True),
                }
            )
        return {
            "binary": sha(cli),
            "scope": "Local packaged CLI, fixed successful claim under --verify. Release spot checks, separate from frozen C harness.",
            "sources": {
                n: sha(HERE / n)
                for n in (
                    "verify_script_delivery.py",
                    "archive_continuity.py",
                    "candidate_zero_tests.py",
                )
            },
            "rows": rows,
        }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    save(Path(sys.argv[2]), check(Path(sys.argv[1]).resolve()))
