"""Check delivery when a command has started but no exit has been observed.

From agents/ with PyYAML and a POSIX host, choose a fresh report path:
python3 -B pending_delivery.py "$cli" "$report" --expect silent
The executable must have configs/orchestral.cli.yaml beside it. All responses
are fixed and local. The negative case deliberately claims success too early.
"""

import argparse
import hashlib
import http.server
import json
import os
import subprocess
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import archive_continuity as fixture

PASS = "The selected check passed."
FAIL = "The selected check exited 7."
CASES = ((False, 7, PASS), (True, 7, FAIL), (True, 0, PASS))


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def running(pid):
    assert pid > 0
    try:
        os.kill(pid, 0)  # POSIX existence check, no signal delivered.
    except ProcessLookupError:
        return False
    return True


def terminal(home):
    (path,) = home.rglob("run-*.json")
    journal = json.loads(path.read_bytes())
    records = journal.get("run", journal)["records"]
    (event,) = (
        row["event"]["payload"]
        for row in records
        if row["event"]["payload"]["type"] in ("delivery_committed", "run_incomplete")
    )
    return event


def verdict(run, event, verify, poll, code, reply, session):
    """Check actual stdout, stderr and committed state. Publish no raw client text."""
    delivered = event["type"] == "delivery_committed"
    assert run.returncode == (0 if delivered else 1)
    assert run.stdout == (reply + "\n" if delivered else "")
    diagnostics = [
        line
        for line in run.stderr.splitlines()
        if line and line != "Model: fixture (provider: cli-openai)"
    ]
    if verify or poll:
        assert delivered == (not verify or (poll and code == 0))
    if not delivered:
        assert len(diagnostics) == 1
        if verify and poll:
            assert (
                "verification_failed:" in diagnostics[0] and "code 7" in diagnostics[0]
            )
            return "verification_failed"
        assert f"session_id={session}" in diagnostics[0]
        if verify:
            assert "verification_pending:" in diagnostics[0]
            return "verification_pending"
        return "withheld"
    issues = event["delivery"]["unresolved_issues"]
    assert diagnostics == [f"Warning: {issue}" for issue in issues]
    assert len(issues) <= 1
    if poll:
        assert not issues
        return "observed"
    return "warned" if issues else "silent"


def observe(cli, cfg, verify, poll, code, reply):
    command = (
        'printf "%s\\n" "$$" >> started.pid; printf BEGIN; sleep 2; '
        f'printf END; printf "%s" {code} >> finished.code; exit {code}'
    )
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), fixture.Fixture) as server,
    ):
        home = Path(tmp).resolve()
        root = home / "project"
        root.mkdir()
        start, finish = root / "started.pid", root / "finished.code"
        requests, session, pid, observed = 0, None, None, None
        output = []

        def decide(body):
            nonlocal requests, session, pid, observed
            requests += 1
            if requests == 1:
                return "exec_command", {"cmd": command, "yield_time_ms": 250}
            assert requests <= 2 + int(poll)
            result = fixture.last(body)["result"]
            assert not result.get("truncated") and not result["stderr"]
            output.append(result["stdout"])
            observed = result.get("exit_code")
            if requests == 2:
                assert result["alive"] is True and observed is None
                session = result["session_id"]
                assert type(session) is int and session > 0
                assert start.exists() and not finish.exists()
                pid = int(start.read_text())
                assert running(pid)
                if poll:
                    return "write_stdin", {
                        "session_id": session,
                        "chars": "",
                        "wait_mode": "completion",
                        "yield_time_ms": 6000,
                    }
            else:
                assert (
                    not result.get("alive")
                    and type(observed) is int
                    and observed == code
                )
            return reply

        server.capacity, server.error, server.decide = 131072, None, decide
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            run = subprocess.run(
                [
                    cli,
                    "--config",
                    cfg,
                    "--session-id",
                    "receipt",
                    "--base-url",
                    f"http://127.0.0.1:{server.server_port}",
                    "--no-skills",
                    "--no-mcp",
                    *(["--verify", command] if verify else []),
                    "Run the selected check and report whether it passed.",
                ],
                cwd=root,
                env={
                    "HOME": str(home),
                    "TMPDIR": str(home),
                    "ORCHESTRAL_HOME": str(home / "config"),
                    "PATH": "/usr/bin:/bin",
                    "OPENAI_API_KEY": "offline",
                    "LC_ALL": "C",
                },
                capture_output=True,
                text=True,
                timeout=15,
                check=False,
            )
        finally:
            server.shutdown()
            thread.join()
        if server.error:
            raise server.error
        assert requests == 2 + int(poll)
        assert output == (["BEGIN", "END"] if poll else ["BEGIN"])
        if not poll:
            # Wait longer than the command's own delay before checking its marker.
            time.sleep(2.4)
        assert start.read_text().splitlines() == [str(pid)] and not running(pid)
        marker = finish.read_text() if finish.exists() else None
        assert marker == (str(code) if poll else None)
        event = terminal(home)
        result = verdict(run, event, verify, poll, code, reply, session)
        return {
            "verify": verify,
            "poll": poll,
            "scripted_exit": code,
            "observed_exit": observed,
            "started_once_and_seen_alive": True,
            "process_gone": True,
            "completion_marker": marker,
            "command_stdout": output,
            "requests": requests,
            "fixed_reply_claims_pass": reply == PASS,
            "cli_exit": run.returncode,
            "stdout_claims_pass": run.stdout.strip() == PASS,
            "terminal": event["type"],
            "verdict": result,
        }


def main():
    if not __debug__:
        raise RuntimeError("assertions required")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cli", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--expect", choices=("silent", "warned", "withheld"), required=True
    )
    args = parser.parse_args()
    if args.output.exists():
        parser.error("choose a fresh output path")
    cli = args.cli.resolve(strict=True)
    cfg = cli.parent / "configs/orchestral.cli.yaml"
    identities = {"cli": sha(cli), "config": sha(cfg)}
    with ThreadPoolExecutor(max_workers=3) as pool:
        jobs = [
            pool.submit(observe, cli, cfg, verify, *case)
            for verify in (False, True)
            for case in CASES
        ]
        rows = [job.result() for job in jobs]
    assert identities == {"cli": sha(cli), "config": sha(cfg)}
    assert [r["verdict"] for r in rows] == [
        args.expect,
        "observed",
        "observed",
        "verification_pending",
        "verification_failed",
        "observed",
    ]
    report = {
        "scope": "One local fixed-reply probe per condition. A missing exit is unknown. No live model or prevalence estimate.",
        "reproduce": f'python3 -B pending_delivery.py "$cli" "$report" --expect {args.expect}',
        **identities,
        "driver": sha(Path(__file__)),
        "fixture": sha(Path(fixture.__file__)),
        "requests": sum(r["requests"] for r in rows),
        "rows": rows,
    }
    with args.output.open("x") as f:
        json.dump(report, f, indent=2)
        f.write("\n")


if __name__ == "__main__":
    main()
