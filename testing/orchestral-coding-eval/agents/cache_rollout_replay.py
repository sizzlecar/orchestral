"""Replay the registered release switch on a replacement CLI without live inference."""

import http.server
import shutil
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

from archive_continuity import Fixture, last
from cache_rollout import COMMANDS, FILES, PROMPT
from exercise_receipts import read
from exercises import HERE, save, sha
from meter import digest


def replay(cli, python, reference):
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Fixture) as server,
    ):
        home = Path(tmp).resolve()
        root = home / "project"
        root.mkdir()
        for name, source in FILES.items():
            (root / name).write_text(source)
        cfg = home / "cli.yaml"
        cfg.write_bytes((cli.parent / "configs/orchestral.cli.yaml").read_bytes())
        seen = []

        def decide(body):
            if body["messages"][-1]["role"] == "tool":
                result = last(body)["result"]
                output = body["messages"][-1]["content"]
                expected = reference[len(seen)]
                assert result["exit_code"] == expected["exit"]
                assert "\n```text\n" + expected["stdout"] + "\n```\n" in output
                seen.append({"exit": result["exit_code"], "stdout": expected["stdout"]})
            if len(seen) == len(COMMANDS):
                return "Done"
            return "exec_command", {"cmd": COMMANDS[len(seen)]}

        server.decide = decide
        server.capacity = 131072
        server.error = None
        worker = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        worker.start()
        try:
            r = subprocess.run(
                [
                    cli,
                    "--config",
                    cfg,
                    "--base-url",
                    f"http://127.0.0.1:{server.server_port}",
                    "--no-skills",
                    "--no-mcp",
                    "--session-id",
                    "replay",
                    PROMPT,
                ],
                cwd=root,
                env={
                    "HOME": tmp,
                    "TMPDIR": tmp,
                    "USER": "benchmark",
                    "ORCHESTRAL_HOME": str(home / "settings"),
                    "PATH": str(python.parent) + ":/usr/bin:/bin",
                    "OPENAI_API_KEY": "offline",
                },
                timeout=25,
                capture_output=True,
                text=True,
                check=False,
            )
        finally:
            server.shutdown()
            worker.join()
        assert (
            not server.error
            and len(seen) == 3
            and r.returncode == 0
            and r.stdout.strip() == "Done"
        ), (server.error, r.stderr[-250:])
        assert all((root / k).read_text() == v for k, v in FILES.items())
        generated = root / "target/rendered"
        assert {p.name: p.read_text() for p in generated.iterdir()} == {
            "lease.py": "limit = 19\n",
            "pool.py": "limit = 36\n",
        }
        return seen


def main(cli, output):
    path = HERE.parent / "reports/2026-12-26-cache-rollout.json"
    prior = read(path)
    plan = prior["plan"]
    assert plan["commands"] == COMMANDS and plan["prompt"] == digest(PROMPT)
    assert plan["files"] == {k: digest(s) for k, s in FILES.items()}
    assert all(sha(HERE / name) == value for name, value in plan["sources"].items())
    reference = prior["rows"]["candidate"]["commands"]
    first, second = prior["same_version_controls"]
    assert [r["stdout"] for r in reference] == [
        "deployed stable\n" + first,
        "deployed next",
        second,
    ]
    python = Path(shutil.which("python3"))
    rows = [replay(cli, python, reference) for _ in range(5)]
    save(
        output,
        {
            "scope": "Offline playback of fixed commands with generated file checks. No model answer or stage credit.",
            "driver": sha(Path(__file__)),
            "fixture": sha(HERE / "archive_continuity.py"),
            "source_report": sha(path),
            "binary": sha(cli),
            "rows": rows,
        },
    )


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    main(*(Path(x).resolve() for x in sys.argv[1:]))
