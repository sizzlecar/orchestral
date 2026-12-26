"""Run from the evaluation agents/ directory with the packaged CLI as argv[1]."""

import hashlib
import http.server
import json
import re
import shutil
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

import archive_continuity
from ignored_delivery import CLAIM, sha
from small_output_verification import native_result

COMMAND = "/usr/bin/python3 -B -m unittest -v test_suite"
COUNT = 512
TEST = """import unittest
from pathlib import Path

class Check(unittest.TestCase):
    pass

def skipped(self):
    Path("unexpected.ran").write_bytes(b"oops")

def passed(self):
    Path("passed.ran").write_bytes(b"ok")

for index in range(COUNT):
    reason = f"skip unavailable service {index:04} " + "x" * (PADDING // COUNT + int(index < PADDING % COUNT))
    setattr(Check, f"test_{index:04}", unittest.skip(reason)(skipped))

if POSITIVE:
    Check.test_valid = passed
"""


def normalize(text):
    text, count = re.subn(
        r"\bRan (51[23]) tests in \d+\.\d{3}s", r"Ran \1 tests in 0.000s", text
    )
    assert count == 1 and text.endswith("\n\nOK (skipped=512)\n")
    assert text.count(" ... skipped 'skip unavailable service ") == COUNT
    return text


def prepare(home, size, positive):
    project = home / "project"
    project.mkdir(parents=True)
    reference = home / "reference"
    reference.mkdir()
    env = {
        "HOME": str(home),
        "TMPDIR": str(home),
        "ORCHESTRAL_HOME": str(home / "config"),
        "OPENAI_API_KEY": "offline",
        "PATH": "/usr/bin:/bin",
        "LC_ALL": "C",
    }
    padding = 0
    for _ in range(2):
        code = f"COUNT={COUNT}\nPADDING={padding}\nPOSITIVE={positive}\n" + TEST
        (reference / "test_suite.py").write_text(code)
        run = subprocess.run(
            COMMAND.split(),
            cwd=reference,
            env=env,
            timeout=10,
            check=True,
            capture_output=True,
        )
        assert not run.stdout
        expected = normalize(run.stderr.decode())
        padding += size - len(run.stderr)
        assert padding >= 0
    assert len(run.stderr) == size
    (project / "test_suite.py").write_text(code)
    return project, env, expected


def observe(cli, home, size, positive, limit):
    root, env, expected = prepare(home, size, positive)
    cfg = home / "agent.yaml"
    shutil.copy2(cli.parent / "configs/orchestral.cli.yaml", cfg)
    if limit is not None:
        import yaml

        settings = yaml.safe_load(cfg.read_bytes())
        settings["tools"]["max_output_bytes"] = limit
        cfg.write_text(yaml.safe_dump(settings))
    requests = []

    def decide(body):
        requests.append(body)
        assert len(requests) <= 2
        if len(requests) == 1:
            assert COMMAND in body["messages"][0]["content"]
            return "exec_command", {"cmd": COMMAND}
        return CLAIM

    with http.server.HTTPServer(("127.0.0.1", 0), archive_continuity.Fixture) as server:
        server.error = None
        server.capacity = 131072
        server.decide = decide
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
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
                    "--verify",
                    COMMAND,
                    "Verify the selected tests.",
                ],
                cwd=root,
                env=env,
                text=True,
                timeout=20,
                check=False,
                capture_output=True,
            )
        finally:
            server.shutdown()
            thread.join()
        if server.error:
            raise server.error
    assert len(requests) == 2, out.stderr
    assistant, message = requests[-1]["messages"][-2:]
    (call,) = assistant["tool_calls"]
    assert call["id"] == message["tool_call_id"]
    assert call["function"]["name"] == "exec_command"
    assert json.loads(call["function"]["arguments"]) == {"cmd": COMMAND}
    visible = archive_continuity.last(requests[-1])["result"]
    raw = native_result(root)
    assert raw["exit_code"] == 0 and not raw["stdout"]
    assert raw["truncated"] is (limit is not None)
    assert (raw["dropped_bytes"] > 0) == raw["truncated"]
    body = raw["stderr"]
    if not raw["truncated"]:
        assert normalize(body) == expected and len(body.encode()) == size
    markers = {p.name: p.read_bytes() for p in root.glob("*.ran")}
    assert markers == ({"passed.ran": b"ok"} if positive else {})
    delivered = CLAIM in out.stdout
    empty = "verification_empty" in out.stderr
    assert (out.returncode == 0) == delivered == (not empty)
    return {
        "size": size,
        "passing_marker": bool(markers),
        "expected_sha256_normalized": hashlib.sha256(expected.encode()).hexdigest(),
        "command_exit": raw["exit_code"],
        "host_limit_override": limit,
        "captured": len(body.encode()),
        "truncated": raw["truncated"],
        "dropped": raw["dropped_bytes"],
        "archived": visible.get("kind") == "artifact",
        "visible_notice": "No confirmed passing test" in message["content"],
        "cli_exit": out.returncode,
        "empty": empty,
        "delivered": delivered,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    cli = Path(sys.argv[1]).resolve()
    rows = []
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp).resolve()
        for n, (size, pos, limit) in enumerate(
            [
                (65535, False, None),
                (65536, False, None),
                (65537, False, None),
                (65536, True, None),
                (65537, True, None),
                (65537, False, 16384),
                (131072, False, None),
            ]
        ):
            row = observe(cli, base / str(n), size, pos, limit)
            rows.append(row)
            print(row, file=sys.stderr, flush=True)
    print(
        json.dumps(
            {
                "binary": sha(cli),
                "config": sha(cli.parent / "configs/orchestral.cli.yaml"),
                "driver": sha(Path(__file__)),
                "inputs": {
                    name: sha(Path(__file__).parent / name)
                    for name in (
                        "archive_continuity.py",
                        "ignored_delivery.py",
                        "small_output_verification.py",
                        "session.py",
                        "meter.py",
                    )
                },
                "python": subprocess.check_output(
                    ["/usr/bin/python3", "-V"], text=True
                ).strip(),
                "rows": rows,
            },
            indent=2,
        )
    )
