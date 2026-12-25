"""Check old-to-new session continuity using only an isolated fixture CLI."""

import argparse
import hashlib
import http.server
import json
import secrets
import subprocess
import tempfile
import threading
from pathlib import Path

import yaml
from archive_continuity import Fixture, last


class Handler(Fixture):
    def send(self, *args):
        try:
            super().send(*args)
        except (BrokenPipeError, ConnectionResetError):
            pass


def check(
    old,
    new,
    cfg,
    interrupt,
    pinned,
    *,
    discovery=False,
    incompatible=False,
    verification=False,
):
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Handler) as server,
    ):
        root = Path(tmp).resolve()
        config = root / "local.yaml"
        settings = yaml.safe_load(cfg.read_bytes())
        settings["agent"].update(max_context_tokens=131072, reserved_output_tokens=4096)
        assert not settings["tools"].get("max_inline_output_bytes")
        if pinned:
            settings["tools"]["max_inline_output_bytes"] = 31744
        config.write_text(yaml.safe_dump(settings))
        before, after = secrets.token_hex(8), secrets.token_hex(8)
        effects = root / "count"
        restore_required = interrupt and (
            incompatible or (not pinned and not discovery)
        )
        marker = secrets.token_hex(18)
        if discovery:
            (root / "API.md").write_text(marker)
        waiting = threading.Event()
        release = threading.Event()
        seen = []
        initial_calls = [False] * (3 if verification else 2)
        continuation = [True] * (2 if verification else 1)
        check_command = "test -s count"

        def decide(body):
            data = json.dumps(body)
            assert before in data
            if discovery:
                assert marker not in data
                assert "API.md" not in data
                assert data.count("project_documentation") == int(after in data)
                if after in data:
                    assert '{"project_documentation":["DEVELOPMENT.md"]}' in str(
                        body["messages"]
                    )
            seen.append(after in data)
            if len(seen) == 1:
                return "exec_command", {"cmd": "printf x >> count; printf recorded"}
            if verification:
                assert check_command in body["messages"][0]["content"]
                if len(seen) == 2 or (after in data and seen.count(True) % 2):
                    return "exec_command", {"cmd": check_command}
                assert last(body)["result"]["exit_code"] == 0
            if len(seen) == len(initial_calls):
                assert last(body)["result"]["exit_code"] == 0
                assert effects.read_text() == "x"
                if interrupt:
                    waiting.set()
                    assert release.wait(10)
                return "Recorded."
            return "Continued."

        server.error = None
        server.decide = decide
        server.capacity = 131072
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        args = [
            "--config",
            config,
            "--session-id",
            "upgrade",
            "--no-skills",
            "--no-mcp",
            "--base-url",
            f"http://127.0.0.1:{server.server_port}",
        ]
        if verification:
            args.extend(["--verify", check_command])
        opts = {
            "cwd": root,
            "env": {
                "HOME": tmp,
                "ORCHESTRAL_HOME": str(root / "config"),
                "TMPDIR": tmp,
                "PATH": "/usr/bin:/bin",
                "OPENAI_API_KEY": "offline",
            },
            "text": True,
            "stdout": subprocess.PIPE,
            "stderr": subprocess.PIPE,
        }
        try:
            with subprocess.Popen([old, *args, before], **opts) as child:
                if interrupt:
                    ready = waiting.wait(8)
                    if child.poll() is None:
                        child.kill()
                    release.set()
                    child.communicate(timeout=5)
                    assert ready and child.returncode < 0, server.error
                else:
                    out, err = child.communicate(timeout=10)
                    assert child.returncode == 0 and out.strip() == "Recorded.", (
                        err,
                        server.error,
                    )
            if discovery:
                (root / "API.md").rename(root / "DEVELOPMENT.md")
            run = subprocess.run([new, *args, after], **opts, timeout=15, check=False)
            if server.error:
                raise server.error
            assert effects.read_text() == "x"
            first_exit = run.returncode
            if restore_required:
                assert (
                    run.returncode == 1
                    and "RunIdConflict" in run.stderr
                    and not run.stdout.strip()
                    and seen == initial_calls
                )
                restore = subprocess.run(
                    [old, *args, after], **opts, timeout=15, check=False
                )
                assert seen == initial_calls + continuation
                assert (
                    restore.returncode == 0 and restore.stdout.strip() == "Continued."
                )
                run = subprocess.run(
                    [new, *args, after], **opts, timeout=15, check=False
                )
            assert seen == initial_calls + continuation * (2 if restore_required else 1)
            assert (
                run.returncode == 0
                and run.stdout.strip() == "Continued."
                and effects.read_text() == "x"
                and seen[-1]
            )
            assert server.error is None
            return {
                "interrupted": interrupt,
                "first_exit": first_exit,
                "pinned": pinned,
                "restored_with_prior": restore_required,
                "exit": run.returncode,
                "calls": seen,
                "executions": len(effects.read_text()),
            }
        finally:
            release.set()
            server.shutdown()
            thread.join()


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("old", "new", "config"):
        parser.add_argument(name, type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--incompatible",
        action="store_true",
        help="Require unfinished runs to fail closed even with a pinned output limit",
    )
    mode.add_argument(
        "--discovery",
        action="store_true",
        help="Compare versions with the same page limits and a new filename index",
    )
    args = parser.parse_args()
    old, new, cfg = (p.resolve(strict=True) for p in (args.old, args.new, args.config))
    print(
        json.dumps(
            {
                "discovery": args.discovery,
                "incompatible": args.incompatible,
                "driver": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                "base_config": hashlib.sha256(cfg.read_bytes()).hexdigest(),
                "binaries": [
                    hashlib.sha256(b.read_bytes()).hexdigest() for b in (old, new)
                ],
                "rows": [
                    check(
                        old,
                        new,
                        cfg,
                        v,
                        k,
                        discovery=args.discovery,
                        incompatible=args.incompatible,
                    )
                    for v, k in ((False, False), (True, False), (True, True))
                ],
            },
            indent=2,
        )
    )
