"""Exercise complete-file replacement through a real CLI and local scripted model."""

import hashlib
import http.server
import json
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

import yaml
from archive_continuity import Fixture


def check(cli, settings, case):
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Fixture) as server,
    ):
        home = Path(tmp).resolve()
        root = home / "project"
        root.mkdir()
        f = root / "notes"
        start = ("abc数据🦀" + "0123456789" * 5 + "\n") * (
            1500 if case == "too_large" else 900
        )
        f.write_text(start)
        cfg = home / "local.yaml"
        config = yaml.safe_load(settings.read_bytes())
        config["agent"].update(max_context_tokens=131072, reserved_output_tokens=4096)
        assert not config["tools"].get("max_inline_output_bytes")
        if case == "pinned":
            config["tools"]["max_inline_output_bytes"] = 8192
        cfg.write_text(yaml.safe_dump(config))
        seen = []

        def decide(body):
            if not seen:
                seen.append("start")
                args = {"path": "notes"}
                if case != "implicit":
                    args["limit"] = 2000
                return "file_read", args
            text = body["messages"][-1]["content"]
            if len(seen) == 1:
                seen.append(start in text)
                if case == "stale":
                    f.write_text("external update")
                return "file_write", {
                    "path": "notes",
                    "mode": "replace",
                    "content": "updated",
                }
            seen.append(json.loads(text.splitlines()[0]))
            return "Done"

        server.decide = decide
        server.capacity = 131072
        server.error = None
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            p = subprocess.run(
                [
                    cli,
                    "--config",
                    cfg,
                    "--base-url",
                    f"http://127.0.0.1:{server.server_port}",
                    "--no-skills",
                    "--no-mcp",
                    "Replace notes after reading it.",
                ],
                cwd=root,
                env={
                    "HOME": tmp,
                    "TMPDIR": tmp,
                    "ORCHESTRAL_HOME": str(home / "settings"),
                    "PATH": "/usr/bin:/bin",
                    "OPENAI_API_KEY": "offline",
                },
                timeout=15,
                capture_output=True,
                text=True,
                check=False,
            )
        finally:
            server.shutdown()
            thread.join()
        assert (
            not server.error
            and p.returncode == 0
            and len(seen) == 3
            and p.stdout.strip() == "Done"
        ), (seen, p.stderr[-300:])
        expected = (
            "updated"
            if case == "complete"
            else "external update"
            if case == "stale"
            else start
        )
        assert f.read_text() == expected
        result = seen[2]["result"]
        assert seen[1] == (case in ("complete", "stale"))
        if case == "complete":
            assert result.get("changed_files") == 1 and not seen[2].get("is_error")
        else:
            assert seen[2]["is_error"] and result["code"] == (
                "file_write_conflict"
                if case == "stale"
                else "file_write_precondition_missing"
            )
        return {
            "case": case,
            "source_bytes": len(start.encode()),
            "visible": seen[1],
            "outcome": result.get("code", "updated"),
            "expected_file": True,
        }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    cli, cfg = (Path(n).resolve(strict=True) for n in sys.argv[1:])
    cases = ["complete", "implicit", "stale", "too_large", "pinned"]
    rows = [check(cli, cfg, k) for i in range(5) for k in cases[i:] + cases[:i]]
    print(
        json.dumps(
            {
                "binary": hashlib.sha256(cli.read_bytes()).hexdigest(),
                "driver": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                "rows": rows,
            },
            indent=2,
        )
    )
