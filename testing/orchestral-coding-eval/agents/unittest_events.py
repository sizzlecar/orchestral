"""Verify the optional unittest example against a real CLI and independent effects."""

import http.server
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

from archive_continuity import Fixture, last
from exercises import save, sha
from ignored_delivery import CLAIM
from notice_probe import SOURCE

TESTS = (
    SOURCE.partition("<<'END'\n")[2].partition("unittest.main()")[0]
    + """
class Extra(unittest.TestCase):
    def test_failed(self):
        self.fail()

    @unittest.expectedFailure
    def test_expected(self):
        self.fail()

    def test_error(self):
        raise RuntimeError()

    def test_only_skips(self):
        with self.subTest():
            self.skipTest("no fixture")

    def test_late_failure(self):
        with self.subTest():
            Path("success.ran").write_text("ok")
        with self.subTest():
            self.fail()
"""
)
# Arguments, passing marker, independent execution expected to succeed.
CASES = {
    "partial": ("-v test_case.Check.test_partial", True, True),
    "skipped": ("-v test_case.Check.test_worker", False, False),
    "setup": ("-q test_case.Offline", False, False),
    "ordinary": ("test_case.Check.test_success", True, True),
    "missing": ("discover -k nowhere", False, False),
    "sub_skip": ("test_case.Extra.test_only_skips", False, False),
    "later_failure": ("test_case.Extra.test_late_failure", True, False),
    "expected_failure": ("test_case.Extra.test_expected", False, False),
    "error": ("test_case.Extra.test_error", False, False),
    "mixed": (
        "-q test_case.Check.test_worker test_case.Check.test_success",
        True,
        True,
    ),
    "discovery": ("discover", True, False),
}


def observe(cli, helper, home, key):
    args, marker, expected = CASES[key]
    root = home / "project"
    root.mkdir(parents=True)
    (root / "verify_unittest.py").write_bytes(helper.read_bytes())
    (root / "test_case.py").write_text(TESTS)
    cmd = f"/usr/bin/python3 -B -m verify_unittest {args}"
    requests = []

    def respond(body):
        requests.append(body)
        if len(requests) == 1:
            assert cmd in body["messages"][0]["content"]
            return "exec_command", {"cmd": cmd}
        assert len(requests) == 2
        return CLAIM

    with http.server.HTTPServer(("127.0.0.1", 0), Fixture) as server:
        server.decide = respond
        server.error = None
        server.capacity = 131072
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            out = subprocess.run(
                [
                    cli,
                    "--config",
                    cli.parent / "configs/orchestral.cli.yaml",
                    "--session-id",
                    "probe",
                    "--base-url",
                    f"http://127.0.0.1:{server.server_port}",
                    "--no-skills",
                    "--no-mcp",
                    "--verify",
                    cmd,
                    "Check the selected tests.",
                ],
                check=False,
                cwd=root,
                env={
                    "HOME": str(home),
                    "TMPDIR": str(home),
                    "ORCHESTRAL_HOME": str(home / "config"),
                    "OPENAI_API_KEY": "offline",
                    "PATH": "/usr/bin:/bin",
                    "LC_ALL": "C",
                },
                capture_output=True,
                text=True,
                timeout=25,
            )
        finally:
            server.shutdown()
            thread.join()
        if server.error:
            raise server.error
    assert len(requests) == 2, out.stderr
    result = last(requests[-1])["result"]
    assert "Ran " in requests[-1]["messages"][-1]["content"] and not result.get(
        "truncated"
    ), (key, result)
    markers = {p.name: p.read_text() for p in root.glob("*.ran")}
    assert markers == ({"success.ran": "ok"} if marker else {})
    assert result["exit_code"] == int(not expected), (key, result)
    assert (CLAIM in out.stdout) == (out.returncode == 0) == expected, (key, out)
    if not expected:
        assert "verification_failed" in out.stderr
    return {
        "case": key,
        "command_exit": result["exit_code"],
        "marker": bool(markers),
        "delivered": CLAIM in out.stdout,
        "exit": out.returncode,
    }


def run(cli, helper):
    with tempfile.TemporaryDirectory() as tmp:
        rows = [
            observe(cli, helper, Path(tmp).resolve() / str(i) / k, k)
            for i in range(5)
            for k in CASES
            if not i or k in ("partial", "skipped", "setup", "later_failure")
        ]
    return {
        "scope": "Real CLI, real Python, fixed model reply. No live scoring.",
        "binary": sha(cli),
        "helper": sha(helper),
        "driver": sha(Path(__file__)),
        "python": subprocess.check_output(
            ["/usr/bin/python3", "-V"], text=True
        ).strip(),
        "rows": rows,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    exe, example, out = map(Path, sys.argv[1:])
    save(out, run(exe.resolve(), example.resolve()))
