"""macOS shell scratch-space controls. No proposed model commands are evaluated."""

import http.server
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

from archive_continuity import Fixture, last
from exercises import save, sha
from scratch_residue import compare, snapshot

CASES = {
    "directory": ("mktemp -d", 'mktemp -d "$TMPDIR/XXXXXX"'),
    "file": ("mktemp", 'mktemp "$TMPDIR/XXXXXX"'),
    "other": ("printf 'mkdir: example: Operation not permitted\n' >&2; exit 1", None),
}


def observed(body):
    result = last(body)["result"]
    content = body["messages"][-1]["content"]
    for stream in ("stdout", "stderr"):
        if stream not in result:
            marker = f'"{stream}" (final newline: '
            value = content.split(marker, 1)[1]
            newline, block = value.split(")\n```text\n", 1)
            assert newline in {"yes", "no"} and block.endswith("\n```\n")
            result[stream] = block.removesuffix("\n```\n") + (
                "\n" if newline == "yes" else ""
            )
    return result


def invoke(cli, mode):
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Fixture) as server,
    ):
        base = Path(tmp).resolve()
        work = base / "project"
        work.mkdir()
        server.capacity = 131072
        server.error = None
        requests = []
        before = snapshot(work)
        trigger, alternative = CASES[mode]
        commands = [trigger]
        if alternative:
            commands.append(
                "set -eu; p=$("
                + alternative
                + '); case "$p" in "$TMPDIR"/*) ;; *) exit 91;; esac; '
                + ('p="$p/data"; ' if mode == "directory" else "")
                + 'printf ok > "$p"; printf "%s\n" "$p"; cat "$p"'
            )

        def decide(body):
            requests.append(body)
            if len(requests) <= len(commands):
                return "exec_command", {
                    "cmd": commands[len(requests) - 1],
                    "wait_mode": "completion",
                }
            return "Done."

        server.decide = decide
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            proc = subprocess.run(
                [
                    cli,
                    "--config",
                    cli.parent / "configs/orchestral.cli.yaml",
                    "--base-url",
                    f"http://127.0.0.1:{server.server_port}",
                    "--session-id",
                    "temporary",
                    "--permissions",
                    "auto",
                    "--input-mode",
                    "none",
                    "--no-skills",
                    "--no-mcp",
                    "Check the temp directory.",
                ],
                cwd=work,
                env={
                    "HOME": str(base),
                    "TMPDIR": str(base),
                    "OPENAI_API_KEY": "offline",
                    "ORCHESTRAL_HOME": str(base / "config"),
                    "PATH": "/usr/bin:/bin",
                    "LC_ALL": "C",
                },
                capture_output=True,
                timeout=15,
                check=False,
            )
        finally:
            server.shutdown()
            thread.join()
        assert (
            server.error is None
            and proc.returncode == 0
            and len(requests) == len(commands) + 1
        ), proc.stderr[-300:]
        outcomes = [observed(b) for b in requests[1:]]
        first = outcomes[0]
        assert (
            first["exit_code"] == 1
            and first["sandbox_backend"] == "macos_seatbelt"
            and not first["truncated"]
        )
        notice = first.get("temp_notice")
        if alternative:
            assert (
                "mktemp:" in first["stderr"]
                and "Operation not permitted" in first["stderr"]
            )
            assert not notice or (
                alternative in notice and "cleanup" in notice and "/var/" not in notice
            )
            second = outcomes[1]
            assert second["exit_code"] == 0 and not second.get("temp_notice")
            p, text = second["stdout"].splitlines()
            assert text == "ok" and Path(p).is_absolute()
            # No deletion command in either method. Observe cleanup, never perform it.
            assert not Path(p).exists()
        else:
            assert not notice
        changes = compare(before, snapshot(work))
        assert (
            not changes["added"] and not changes["removed"] and not changes["modified"]
        ), changes
        return {
            "case": mode,
            "exit": 1,
            "notice": notice,
            "private_write_read_and_reclaimed": True if alternative else None,
            "residue": False,
        }


if __name__ == "__main__":
    if not __debug__ or sys.platform != "darwin":
        raise RuntimeError("macOS with assertions required")
    cli, out = map(Path, sys.argv[1:])
    assert not out.exists()
    rows = [invoke(cli.resolve(), k) for i in range(3) for k in CASES]
    assert rows[:3] * 3 == rows
    print(rows[:3])
    save(
        out,
        {
            "scope": "Local scripted clients always issue a fixed second operation for file and directory, regardless of hint. Does not establish model recovery.",
            "cli": sha(cli),
            "driver": sha(Path(__file__)),
            "cases": CASES,
            "rows": rows,
        },
    )
