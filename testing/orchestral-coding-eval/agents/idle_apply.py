"""Replay one DevIdle edit proposal in a private copy. Never run the edited code."""

import http.server
import json
import stat
import subprocess
import tempfile
import threading
from pathlib import Path

import yaml

from action_trace import decode
from edit_capture import Capture
from native import client
from patch_context_replay import parts

FILES = frozenset(("meter_timing.py", "test_meter_timing.py", "score.py", "README.md"))


def _script(calls):
    if not isinstance(calls, list) or not calls:
        raise ValueError("missing_calls")
    script = []
    paths = set()
    for call in calls:
        if not isinstance(call, dict) or set(call) != {"name", "arguments"}:
            raise ValueError("invalid_call")
        name, args = call["name"], call["arguments"]
        if not isinstance(args, dict) or "workspace" in args:
            raise ValueError("invalid_arguments")
        if name == "file_edit":
            if not isinstance(args.get("path"), str):
                raise ValueError("invalid_path")
            paths.add(args["path"])
        elif name == "apply_patch":
            if set(args) != {"patch"} or not isinstance(args["patch"], str):
                raise ValueError("invalid_patch")
            try:
                targets = parts(args["patch"])
            except ValueError:
                raise ValueError("invalid_patch") from None
            if not targets:
                raise ValueError("empty_patch")
            paths.update(targets)
        else:
            raise ValueError("unsupported_tool")
        if not paths <= FILES:
            raise ValueError("outside_scope")
        script.append((name, json.dumps(args, allow_nan=False)))
    return script, paths


def _snapshot(root):
    files = {}
    for name in FILES:
        path = root / name
        try:
            info = path.lstat()
        except FileNotFoundError:
            continue
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("unsafe_source")
        files[name] = path.read_bytes()
    return files


def _replay(cli, cfg, base, work, script):
    settings = yaml.safe_load(cfg.read_bytes())
    settings["agent"]["project_instructions"]["enabled"] = False
    settings["agent"]["model_retry"]["max_retries"] = 0
    settings["tools"]["exec"].update(enabled=False, allow_host_execution=False)
    settings["journal"]["root_dir"] = str(base / "journal")
    settings["artifacts"]["root_dir"] = str(base / "artifacts")
    config = base / "config.yaml"
    config.write_text(yaml.safe_dump(settings))
    env = {
        "HOME": str(base),
        "TMPDIR": str(base),
        "PATH": "/usr/bin:/bin",
        "OPENAI_API_KEY": "offline",
        "LC_ALL": "C",
    }
    with http.server.HTTPServer(("127.0.0.1", 0), Capture) as server:
        server.script = [script]
        server.seen = []
        cmd = client(
            "orch",
            cli.resolve(strict=True),
            base,
            f"http://127.0.0.1:{server.server_port}/v1",
            config,
            "idle",
            "Apply the requested edits only.",
            "gpt-6-luna",
            False,
            env,
            4096,
        )
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            proc = subprocess.run(
                cmd,
                check=False,
                cwd=work,
                env=env,
                capture_output=True,
                stdin=subprocess.DEVNULL,
                timeout=20,
            )
        finally:
            server.shutdown()
            thread.join()
    if proc.returncode or proc.stdout.strip() != b"OK" or len(server.seen) != 2:
        raise RuntimeError(
            f"unexpected CLI replay (exit {proc.returncode}, requests {len(server.seen)})"
        )
    (journal,) = (base / "journal").rglob("session-*.json")
    return decode("orch", json.loads(journal.read_bytes()), 1)


def apply(cli: Path, cfg: Path, root: Path, calls: list[dict]) -> dict:
    """Copy back only a completely applied batch. Infrastructure errors propagate."""
    try:
        script, paths = _script(calls)
        if root.is_symlink() or not root.is_dir():
            raise ValueError("unsafe_workspace")
        initial = _snapshot(root)
    except ValueError as error:
        return {"applied": False, "files": [], "reason": str(error)}

    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp).resolve()
        work = base / "workspace"
        work.mkdir()
        for name, content in initial.items():
            (work / name).write_bytes(content)
        actions = _replay(cli, cfg, base, work, script)
        if [{"name": a.tool, "arguments": a.args} for a in actions] != calls:
            raise RuntimeError("unmatched edit replay")
        final = _snapshot(work)
        changed = sorted(n for n in FILES if initial.get(n) != final.get(n))
        if (
            any(p.name not in FILES for p in work.iterdir())
            or not set(changed) <= paths
        ):
            raise RuntimeError("unexpected workspace change")
        errors = [i for i, a in enumerate(actions) if a.error is not False]
        if errors:
            return {
                "applied": False,
                "files": [],
                "reason": "tool_rejected",
                "errors": errors,
                "codes": [actions[i].result.get("code", "unknown") for i in errors],
                "staged_files": changed,
            }
        if not changed:
            return {"applied": False, "files": [], "reason": "unchanged"}
        if _snapshot(root) != initial:
            raise RuntimeError("source changed during replay")
        for name in changed:
            if name in final:
                (root / name).write_bytes(final[name])
            else:
                (root / name).unlink()
        return {"applied": True, "files": changed}
